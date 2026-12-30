# This file and its contents are licensed under the Timescale License.
# Please see the included NOTICE for copyright information and
# LICENSE-TIMESCALE for a copy of the license.

use strict;
use warnings;
use TimescaleNode;
use PostgreSQL::Test::Utils qw(slurp_file);
use Time::HiRes             qw(usleep);
use Test::More tests => 5;

# This test checks that a job crash is reported in the job errors table
# (that is, a record gets inserted into the table _timescaledb_internal.job_errors).
# We cannot do that with a regression test because the server will not recover after
# a crash in that case

my $node = TimescaleNode->create('job_crash_log');

# by default PostgresNode doesn't doesn't restart after a crash
# taken from 013_crash_restart.pl
$node->safe_psql(
	'postgres',
	q[ALTER SYSTEM SET restart_after_crash = 1;
				   ALTER SYSTEM SET log_connections = 1;
				   SELECT pg_reload_conf();]);

# create proc to run as job
my $query = <<'END_OF_SQL';
CREATE OR REPLACE PROCEDURE custom_proc_sleep60(jobid int, config jsonb) LANGUAGE PLPGSQL AS
$$
BEGIN
 RAISE NOTICE 'im about to sleep for 60 seconds, plenty of time for you to kill me';
 perform pg_sleep(60);
END
$$;
END_OF_SQL

my $ret = $node->safe_psql('postgres', "$query");

my $query_add =
  q[select add_job('custom_proc_sleep60', '5 minutes', initial_start => now())];
my $jobid = $node->safe_psql('postgres', "$query_add");
is($jobid, 1000, 'job was added');

my $query_pid_exists = <<"END_OF_QUERY";
select count(*) from pg_stat_activity
where application_name like 'User-Defined Action%'
   and query like '%custom_proc_sleep60%'
END_OF_QUERY
# select the pid of this job in order to kill it
my $query_pid = <<"END_OF_QUERY";
select pid from pg_stat_activity
where application_name like 'User-Defined Action%'
   and query like '%custom_proc_sleep60%'
END_OF_QUERY

ok($node->poll_query_until('postgres', "$query_pid_exists", '1'));

my $pid = $node->safe_psql('postgres', "$query_pid");
isnt($pid, "", "check the pid is not null");
# now kill the one backend
my $int_pid = int($pid);

# The server log can be outside the data directory and shared with other
# servers, so look for the lines from this postmaster only.
my $logdir = $node->safe_psql('postgres', 'SHOW log_directory');
$logdir = $node->data_dir . "/$logdir" unless $logdir =~ m{^/};
my $pglog = "$logdir/" . $node->safe_psql('postgres', 'SHOW log_filename');
my ($postmaster_pid) =
  split /\n/, slurp_file($node->data_dir . '/postmaster.pid');
my $log_offset = -s $pglog;
kill 9, $int_pid;

# Wait for the postmaster to notice the crash and restart. Send no query
# while polling, since psql can exit before reading it while the server
# is still starting up.
my $attempts = 10 * $PostgreSQL::Test::Utils::timeout_default;
while (slurp_file($pglog, $log_offset) !~
	/\[$postmaster_pid\].*all server processes terminated; reinitializing/)
{
	die "server did not restart after the crash" if --$attempts <= 0;
	usleep(100_000);
}
is($node->poll_query_until('postgres', undef, ''),
	1, "reconnected after SIGKILL");

# The restarted scheduler records the crash when it loads its jobs, which can
# be after we can connect again, so wait for the row
ok( $node->poll_query_until(
		'postgres',
		'select count(*) from _timescaledb_internal.bgw_job_stat_history where job_id = 1000 and succeeded is false',
		'1'),
	"there is a row for the crash in the error log");

done_testing();
