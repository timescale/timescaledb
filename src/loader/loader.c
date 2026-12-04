/*
 * This file and its contents are licensed under the Apache License 2.0.
 * Please see the included NOTICE for copyright information and
 * LICENSE-APACHE for a copy of the license.
 */

#include <postgres.h>
#include <access/heapam.h>
#include <access/parallel.h>
#include <access/xact.h>
#include <catalog/pg_database.h>
#include <commands/dbcommands.h>
#include <commands/defrem.h>
#include <commands/user.h>
#include <nodes/print.h>
#include <parser/analyze.h>
#include <pg_config.h>
#include <postmaster/bgworker.h>
#include <storage/ipc.h>
#include <tcop/utility.h>
#include <utils/acl.h>
#include <utils/guc.h>
#include <utils/inval.h>

#include "compat/compat.h"
#include "config.h"
#include "export.h"
#include "extension_constants.h"
#include "extension_utils.c"

#include "loader/bgw_counter.h"
#include "loader/bgw_interface.h"
#include "loader/bgw_launcher.h"
#include "loader/bgw_message_queue.h"
#include "loader/function_telemetry.h"
#include "loader/loader.h"
#include "loader/lwlocks.h"
#include "loader/tenant_tracker_shmem.h"
#include "loader/ts_stats_handles.h"

/*
 * Loading process:
 *
 *   1. _PG_init starts up cluster-wide background worker stuff, and sets the
 *      post_parse_analyze_hook (a postgres-defined hook which is called after
 *      every statement is parsed) to our function post_analyze_hook, plus a
 *      ProcessUtility shim keeping TimescaleDB last in the hook chain.
 *   2. When a command is run with timescale not loaded, post_analyze_hook:
 *        a. Gets the extension version.
 *        b. Loads the versioned extension.
 *        c. Sets the post_parse_analyze_hook back to what it was before we
 *           loaded the versioned extension (this hook eventually called our
 *           post_analyze_hook, but may not be our function, for instance, if
 *           another extension is loaded).
 *        d. Calls the prev_post_parse_analyze_hook.
 *   3. When the versioned extension loads, do_load captures its ProcessUtility
 *      handler into the shim slot (see loader_process_utility).
 *
 * Some notes on design:
 *
 * We do not check for the installation of the extension upon loading the extension and instead rely
 * on a hook for a few reasons:
 *
 * 1) We probably can't:
 *    - The shared_preload_libraries is called in PostmasterMain which is way before InitPostgres is
 *      called. Note: This happens even before the fork of the backend, so we don't even know which
 *      database this is for.
 *    - This means we cannot query for the existence of the extension yet because the caches are
 *      initialized in InitPostgres.
 *
 * 2) We actually don't want to load the extension in two cases:
 *    a) We are upgrading the extension.
 *    b) We set the guc timescaledb.disable_load.
 *
 * 3) We include a section for the bgw launcher and some workers below the rest, separated with its
 *    own notes, some function definitions are included as they are referenced by other loader
 *    functions.
 *
 */

TS_MODULE_MAGIC("timescaledb-loader");

#define POST_LOAD_INIT_FN "ts_post_load_init"
#define GUC_LAUNCHER_POLL_TIME_MS MAKE_EXTOPTION("bgw_launcher_poll_time")

/*
 * The loader really shouldn't load if we're in a parallel worker as there is a
 * separate infrastructure for loading libraries inside of parallel workers. The
 * issue is that IsParallelWorker() doesn't work on Windows because the var used
 * is not dll exported correctly, so we have an alternate macro that looks for
 * the parallel worker flags in MyBgworkerEntry, if it exists.
 */

#define CalledInParallelWorker()                                                                   \
	(MyBgworkerEntry != NULL && (MyBgworkerEntry->bgw_flags & BGWORKER_CLASS_PARALLEL) != 0)

/* was the versioned-extension loaded*/
static bool loader_present = true;

int ts_guc_bgw_launcher_poll_time = BGW_LAUNCHER_POLL_TIME_MS;

/* This is the hook that existed before the loader was installed */
static post_parse_analyze_hook_type prev_post_parse_analyze_hook;
static shmem_startup_hook_type prev_shmem_startup_hook;
static shmem_request_hook_type prev_shmem_request_hook;
static ProcessUtility_hook_type prev_ProcessUtility_hook;
static ProcessUtility_hook_type versioned_ProcessUtility_hook;

typedef struct TsExtension
{
	/*
	 * Static data
	 */

	/* Name of the extension (must be part of the so file name) */
	char const *const name;
	/* Name of the schema for table_name. */
	char const *const schema_name;
	/* Name of the table whose existence indicates the extension is loaded. */
	char const *const table_name;
	/* Name of the GUC for disabling loading this extension. */
	char const *const guc_disable_load_name;

	/*
	 * Run-time state
	 */

	/* Current value of this extension's disable GUC. */
	bool guc_disable_load;

	/* Shared object library version loaded; empty if none. */
	char soversion[MAX_VERSION_LEN];

	/*
	 * soversion is published before the load finishes so a version change
	 * still hits the FATAL check below. This is set only after ts_post_load_init
	 * returns, so a cancelled first statement retries instead of skipping
	 * TSL init (#10711).
	 */
	bool load_complete;
} TsExtension;

TsExtension extensions[] = {
	/* Redundant default initializers are here because we compile with
	 * `-Werror -Wmissing-field-initializers` for our PG13 build... */
	{
		.name = EXTENSION_NAME,
		.schema_name = CACHE_SCHEMA_NAME,
		.table_name = EXTENSION_PROXY_TABLE,
		.guc_disable_load_name = MAKE_EXTOPTION("disable_load"),
		.guc_disable_load = false,
		.soversion = "",
		.load_complete = false,
	},
	{
		.name = "timescaledb_osm",
		.schema_name = "_osm_catalog",
		.table_name = "metadata",
		.guc_disable_load_name = "timescaledb_osm.disable_load",
		.guc_disable_load = false,
		.soversion = "",
		.load_complete = false,
	},
	{
		.name = "timescaledb_lake",
		.schema_name = "_timescaledb_lake_catalog",
		.table_name = "metadata",
		.guc_disable_load_name = "timescaledb_lake.disable_load",
		.guc_disable_load = false,
		.soversion = "",
		.load_complete = false,
	},
};

inline static void extension_check(TsExtension * /*ext*/);

static bool
extension_is_loaded(TsExtension const *const ext)
{
	/* The extension is loaded when the version is set to a non-null string */
	return ext->soversion[0] != '\0';
}

extern char *
ts_loader_extension_version(void)
{
	return extension_version(EXTENSION_NAME);
}

extern bool
ts_loader_extension_exists(void)
{
	return extension_exists(EXTENSION_NAME);
}

static bool
drop_statement_drops_extension(DropStmt const *const stmt, TsExtension const *const ext)
{
	if (!extension_exists(ext->name))
	{
		return false;
	}

	if (stmt->removeType == OBJECT_EXTENSION)
	{
		if (list_length(stmt->objects) == 1)
		{
			char *ext_name;
			void *name = linitial(stmt->objects);

			ext_name = strVal(name);
			if (strcmp(ext_name, ext->name) == 0)
			{
				return true;
			}
		}
	}
	return false;
}

static Oid
extension_owner(TsExtension const *const ext)
{
	Datum result;
	Relation rel;
	SysScanDesc scandesc;
	HeapTuple tuple;
	ScanKeyData entry[1];
	bool is_null = true;
	Oid extension_owner = InvalidOid;

	rel = table_open(ExtensionRelationId, AccessShareLock);

	ScanKeyInit(&entry[0],
				Anum_pg_extension_extname,
				BTEqualStrategyNumber,
				F_NAMEEQ,
				CStringGetDatum(ext->name));

	scandesc = systable_beginscan(rel, ExtensionNameIndexId, true, NULL, 1, entry);

	tuple = systable_getnext(scandesc);

	/* We assume that there can be at most one matching tuple */
	if (HeapTupleIsValid(tuple))
	{
		result = heap_getattr(tuple, Anum_pg_extension_extowner, RelationGetDescr(rel), &is_null);

		if (!is_null)
		{
			extension_owner = ObjectIdGetDatum(result);
		}
	}

	systable_endscan(scandesc);
	table_close(rel, AccessShareLock);

	if (!OidIsValid(extension_owner))
	{
		elog(ERROR, "extension not found while getting owner");
	}

	return extension_owner;
}

static bool
drop_owned_statement_drops_extension(DropOwnedStmt const *const stmt, TsExtension const *const ext)
{
	Oid extension_owner_oid;
	List *role_ids;
	ListCell *lc;

	if (!extension_exists(ext->name))
	{
		return false;
	}

	Assert(IsTransactionState());
	extension_owner_oid = extension_owner(ext);

	role_ids = roleSpecsToIds(stmt->roles);

	/* Check privileges */
	foreach (lc, role_ids)
	{
		Oid role_id = lfirst_oid(lc);

		if (role_id == extension_owner_oid)
		{
			return true;
		}
	}
	return false;
}

static bool
should_load_on_variable_set(Node const *const utility_stmt, TsExtension const *const ext)
{
	VariableSetStmt *stmt = (VariableSetStmt *) utility_stmt;

	switch (stmt->kind)
	{
		case VAR_SET_VALUE:
		case VAR_SET_DEFAULT:
		case VAR_RESET:
			/* Do not load when setting the guc to disable load */
			return stmt->name == NULL || strcmp(stmt->name, ext->guc_disable_load_name) != 0;
		default:
			return true;
	}
}

static bool
should_load_on_alter_extension(Node const *const utility_stmt, TsExtension const *const ext)
{
	AlterExtensionStmt *stmt = (AlterExtensionStmt *) utility_stmt;

	if (strcmp(stmt->extname, ext->name) != 0)
	{
		return true;
	}

	/* disallow loading two .so from different versions */
	if (extension_is_loaded(ext))
	{
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("extension \"%s\" cannot be updated after the old version has already been "
						"loaded",
						stmt->extname),
				 errhint("Start a new session and execute ALTER EXTENSION as the first command. "
						 "Make sure to pass the \"-X\" flag to psql.")));
	}
	/* do not load the current (old) version's .so */
	return false;
}

static bool
should_load_on_create_extension(Node const *const utility_stmt, TsExtension const *const ext)
{
	CreateExtensionStmt *stmt = (CreateExtensionStmt *) utility_stmt;

	if (strcmp(stmt->extname, ext->name) != 0)
	{
		return false;
	}

	/* If set, a library has already been loaded */
	if (!extension_is_loaded(ext))
	{
		return true;
	}

	/*
	 * If the extension exists and the create statement has an IF NOT EXISTS
	 * option, we continue without loading and let CREATE EXTENSION bail out
	 * with a standard NOTICE. We can only do this if the extension actually
	 * exists (is created), or else we might potentially load the shared
	 * library of another version of the extension. Loading typically happens
	 * on CREATE EXTENSION (via CREATE FUNCTION as SQL files are installed)
	 * even if we do not explicitly load the library here. If we load another
	 * version of the library, in addition to the currently loaded version, we
	 * might taint the backend.
	 */
	if (extension_exists(ext->name) && stmt->if_not_exists)
	{
		return false;
	}

	/*
	 * If the extension does not exist (e.g., was dropped via DROP SCHEMA
	 * CASCADE) but the same version of the shared library is already loaded
	 * in this session, allow the CREATE EXTENSION to proceed without
	 * reloading. The .so is already in memory with all hooks in place, so
	 * CREATE EXTENSION just needs to install the SQL objects.
	 *
	 * We only allow this when no explicit VERSION is specified (meaning the
	 * default version from the control file will be used, which matches the
	 * loaded .so) or when the specified VERSION matches the loaded version.
	 */
	if (!extension_exists(ext->name))
	{
		char *requested_version = NULL;
		ListCell *lc;

		foreach (lc, stmt->options)
		{
			DefElem *d = (DefElem *) lfirst(lc);

			if (strcmp(d->defname, "new_version") == 0)
			{
				requested_version = defGetString(d);
				break;
			}
		}

		if (requested_version == NULL || strcmp(requested_version, ext->soversion) == 0)
		{
			return false;
		}
	}

	/* disallow loading two .so from different versions */
	ereport(ERROR,
			(errcode(ERRCODE_DUPLICATE_OBJECT),
			 errmsg("extension \"%s\" has already been loaded with another version", stmt->extname),
			 errdetail("The loaded version is \"%s\".", ext->soversion),
			 errhint("Start a new session and execute CREATE EXTENSION as the first command. "
					 "Make sure to pass the \"-X\" flag to psql.")));
	return false;
}

static bool
should_load_on_transaction(Node const *const utility_stmt)
{
	TransactionStmt *stmt = (TransactionStmt *) utility_stmt;

	/*
	 * Do not load the extension just to open a transaction. This lets ALTER
	 * EXTENSION ... UPDATE run as the first extension-touching command inside
	 * a transaction block instead of failing because BEGIN already loaded the
	 * old version.
	 */
	switch (stmt->kind)
	{
		case TRANS_STMT_BEGIN:
		case TRANS_STMT_START:
			return false;
		default:
			return true;
	}
}

static bool
load_utility_cmd(Node const *const utility_stmt, TsExtension const *const ext)
{
	switch (nodeTag(utility_stmt))
	{
		case T_VariableSetStmt:
			return should_load_on_variable_set(utility_stmt, ext);
		case T_AlterExtensionStmt:
			return should_load_on_alter_extension(utility_stmt, ext);
		case T_CreateExtensionStmt:
			return should_load_on_create_extension(utility_stmt, ext);
		case T_TransactionStmt:
			return should_load_on_transaction(utility_stmt);
		case T_DropStmt:
			return !drop_statement_drops_extension((DropStmt *) utility_stmt, ext);
		default:
			return true;
	}
}

/*
 * The hook runs before PostgreSQL checks database ownership, so skip the
 * message for other users and let PostgreSQL raise the permission error.
 */
static bool
is_db_owner(Oid db_oid)
{
	return OidIsValid(db_oid) && object_ownercheck(DatabaseRelationId, db_oid, GetUserId());
}

/* Whether the database may be used as template for CREATE DATABASE */
static bool
database_usable_as_template(const Oid db_oid)
{
	Relation pg_database;
	ScanKeyData entry[1];
	SysScanDesc scan;
	HeapTuple dbtuple;
	Form_pg_database dbform;
	bool usable = false;

	pg_database = table_open(DatabaseRelationId, AccessShareLock);
	ScanKeyInit(&entry[0],
				Anum_pg_database_oid,
				BTEqualStrategyNumber,
				F_OIDEQ,
				ObjectIdGetDatum(db_oid));
	scan = systable_beginscan(pg_database, DatabaseOidIndexId, true, NULL, 1, entry);

	dbtuple = systable_getnext(scan);

	/* We assume that there can be at most one matching tuple */
	if (!HeapTupleIsValid(dbtuple))
	{
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_DATABASE),
				 errmsg("database with OID \"%u\" does not exist", db_oid)));
	}

	dbform = (Form_pg_database) GETSTRUCT(dbtuple);
	usable = dbform->datallowconn && (dbform->datistemplate || is_db_owner(db_oid));

	systable_endscan(scan);
	table_close(pg_database, AccessShareLock);

	return usable;
}

static void
#if PG19_GE
post_analyze_hook(ParseState *pstate, Query *query, const JumbleState *jstate)
#else
post_analyze_hook(ParseState *pstate, Query *query, JumbleState *jstate)
#endif
{
	if (query->commandType == CMD_UTILITY)
	{
		switch (nodeTag(query->utilityStmt))
		{
			case T_DropStmt:
				for (size_t i = 0; i < sizeof(extensions) / sizeof(TsExtension); ++i)
				{
					if (drop_statement_drops_extension((DropStmt *) query->utilityStmt,
													   &extensions[i]))
					{
						/*
						 * if we drop the extension we should restart (in case of
						 * a rollback) the scheduler
						 */
						ts_bgw_message_send_and_wait(RESTART, MyDatabaseId);
						break;
					}
				}
				break;
			case T_DropOwnedStmt:
				for (size_t i = 0; i < sizeof(extensions) / sizeof(TsExtension); ++i)
				{
					if (drop_owned_statement_drops_extension((DropOwnedStmt *) query->utilityStmt,
															 &extensions[i]))
					{
						ts_bgw_message_send_and_wait(RESTART, MyDatabaseId);
						break;
					}
				}
				break;
			default:

				break;
		}
	}
	for (size_t i = 0; i < sizeof(extensions) / sizeof(TsExtension); ++i)
	{
		TsExtension *const ext = &extensions[i];

		/* timescaledb.disable_load prevents loading of all extensions.
		 * timescaledb_osm.disable_load prevents loading of timescaledb_osm.
		 * If we ever had a third extension to load, we might need to make
		 * this smarter, but not today. */
		bool const disable_load = extensions[0].guc_disable_load || ext->guc_disable_load;

		if (!disable_load &&
			(query->commandType != CMD_UTILITY || load_utility_cmd(query->utilityStmt, ext)))
		{
			extension_check(ext);
		}
	}

	if (prev_post_parse_analyze_hook != NULL)
	{
		prev_post_parse_analyze_hook(pstate, query, jstate);
	}
}

static void
timescaledb_shmem_startup_hook(void)
{
	if (prev_shmem_startup_hook)
	{
		prev_shmem_startup_hook();
	}
	ts_bgw_counter_shmem_startup();
	ts_bgw_message_queue_shmem_startup();
	ts_lwlocks_shmem_startup();
	ts_tenant_tracker_shmem_startup();
	ts_function_telemetry_shmem_startup();
	ts_stats_shmem_startup();
}

static void
timescaledb_shmem_request_hook(void)
{
	if (prev_shmem_request_hook)
	{
		prev_shmem_request_hook();
	}

	ts_bgw_counter_shmem_alloc();
	ts_bgw_message_queue_alloc();
	ts_lwlocks_shmem_alloc();
	ts_tenant_tracker_shmem_alloc();
	ts_function_telemetry_shmem_alloc();
	ts_stats_shmem_request();
}

/*
 * Stop the scheduler of a database before a command that needs the database
 * to be unused. Runs from ProcessUtility so that the message is only sent
 * for commands PostgreSQL will accept.
 *
 * The scheduler is started again only after the command, since a running
 * scheduler would make the command fail with the database in use.
 *
 * Returns the database whose scheduler must be restarted after the command,
 * or InvalidOid.
 */
static Oid
notify_bg_workers_of_database_command(Node *stmt, ProcessUtilityContext context)
{
	Oid restart_db_oid = InvalidOid;

	switch (nodeTag(stmt))
	{
		case T_AlterDatabaseStmt:
		{
			AlterDatabaseStmt *alter = (AlterDatabaseStmt *) stmt;

			if (list_length(alter->options) == 1)
			{
				DefElem *option = linitial(alter->options);

				if (option->defname && strcmp(option->defname, "tablespace") == 0)
				{
					Oid db_oid = get_database_oid(alter->dbname, false);

					if (is_db_owner(db_oid))
					{
						ts_bgw_message_send_and_wait(STOP, db_oid);
						restart_db_oid = db_oid;
					}
				}
			}
			break;
		}
		case T_CreatedbStmt:
		{
			CreatedbStmt *createdb = (CreatedbStmt *) stmt;
			ListCell *lc;

			foreach (lc, createdb->options)
			{
				DefElem *option = lfirst(lc);

				if (option->defname != NULL && option->arg != NULL &&
					strcmp(option->defname, "template") == 0)
				{
					Oid db_oid = get_database_oid(defGetString(option), false);

					if (have_createdb_privilege() && OidIsValid(db_oid) &&
						database_usable_as_template(db_oid))
					{
						ts_bgw_message_send_and_wait(STOP, db_oid);
						restart_db_oid = db_oid;
					}
				}
			}
			break;
		}
		case T_DropdbStmt:
		{
			DropdbStmt *dropdb = (DropdbStmt *) stmt;
			/*
			 * The current database might not have TimescaleDB installed but
			 * the database we are dropping might.
			 */
			Oid db_oid = get_database_oid(dropdb->dbname, dropdb->missing_ok);

			/* PostgreSQL rejects DROP DATABASE inside a transaction block or function */
			if (is_db_owner(db_oid) && context == PROCESS_UTILITY_TOPLEVEL && !IsTransactionBlock())
			{
				ereport(LOG,
						(errmsg("TimescaleDB background worker scheduler for database %u will be "
								"stopped",
								db_oid)));
				ts_bgw_message_send_and_wait(STOP, db_oid);
			}
			break;
		}
		case T_RenameStmt:
		{
			RenameStmt *rename = (RenameStmt *) stmt;

			if (rename->renameType == OBJECT_DATABASE)
			{
				Oid db_oid = get_database_oid(rename->subname, rename->missing_ok);

				/* The database keeps its OID, so the scheduler can reconnect */
				if (is_db_owner(db_oid) && have_createdb_privilege())
				{
					ts_bgw_message_send_and_wait(STOP, db_oid);
					restart_db_oid = db_oid;
				}
			}
			break;
		}
		default:
			break;
	}

	return restart_db_oid;
}

/*
 * Loader ProcessUtility shim, installed at preload time so later-preloaded
 * hooks (e.g., pgaudit) run first. Needed because TimescaleDB handles some
 * commands itself (e.g., hypertable COPY) without chaining. The handler is
 * captured at load time (see do_load); until then chain to the previous hook.
 */
static void
loader_process_utility(PlannedStmt *pstmt, const char *queryString, bool readOnlyTree,
					   ProcessUtilityContext context, ParamListInfo params,
					   QueryEnvironment *queryEnv, DestReceiver *dest, QueryCompletion *qc)
{
	ProcessUtility_hook_type hook;
	volatile Oid restart_db_oid;

	restart_db_oid = notify_bg_workers_of_database_command(pstmt->utilityStmt, context);

	if (versioned_ProcessUtility_hook != NULL)
	{
		hook = versioned_ProcessUtility_hook;
	}
	else if (prev_ProcessUtility_hook != NULL)
	{
		hook = prev_ProcessUtility_hook;
	}
	else
	{
		hook = standard_ProcessUtility;
	}

	if (!OidIsValid(restart_db_oid))
	{
		hook(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
		return;
	}

	PG_TRY();
	{
		hook(pstmt, queryString, readOnlyTree, context, params, queryEnv, dest, qc);
	}
	PG_FINALLY();
	{
		/*
		 * Start the scheduler again, also when the command failed. Hold
		 * interrupts so a cancel cannot skip the restart.
		 */
		HOLD_INTERRUPTS();
		ts_bgw_message_send_and_wait(RESTART, restart_db_oid);
		RESUME_INTERRUPTS();
	}
	PG_END_TRY();
}

static void
extension_mark_loader_present()
{
	void **presentptr = find_rendezvous_variable(RENDEZVOUS_LOADER_PRESENT_NAME);

	*presentptr = &loader_present;
}

void
_PG_init(void)
{
	if (!process_shared_preload_libraries_in_progress)
	{
		extension_load_without_preload();
	}
	extension_mark_loader_present();

	elog(INFO, "timescaledb loaded");

	ts_bgw_cluster_launcher_init();
	ts_bgw_counter_setup_gucs();
	ts_bgw_interface_register_api_version();

	/* This is a safety-valve variable to prevent loading the full extension */
	for (size_t i = 0; i < sizeof(extensions) / sizeof(TsExtension); ++i)
	{
		TsExtension *const ext = &extensions[i];
		DefineCustomBoolVariable(ext->guc_disable_load_name,
								 "Disable the loading of the actual extension",
								 NULL,
								 &ext->guc_disable_load,
								 false,
								 PGC_USERSET,
								 0,
								 NULL,
								 NULL,
								 NULL);
	}

	DefineCustomIntVariable(GUC_LAUNCHER_POLL_TIME_MS,
							"Launcher timeout value in milliseconds",
							"Configure the time the launcher waits "
							"to look for new TimescaleDB instances",
							&ts_guc_bgw_launcher_poll_time,
							BGW_LAUNCHER_POLL_TIME_MS, /* 10 ms or 60 seconds */
							10,						   /* min: 10ms */
							PG_INT32_MAX,			   /* PG_INT16_MAX would be too small  */
							PGC_POSTMASTER,
							0,
							NULL,
							NULL,
							NULL);

	/*
	 * Cannot check for extension here since not inside a transaction yet. Nor
	 * do we even have an assigned database yet.
	 * Using the post_parse_analyze_hook since it's the earliest available
	 * hook.
	 */
	prev_post_parse_analyze_hook = post_parse_analyze_hook;
	/* register shmem startup hook for the background worker stuff */
	prev_shmem_startup_hook = shmem_startup_hook;

	post_parse_analyze_hook = post_analyze_hook;
	shmem_startup_hook = timescaledb_shmem_startup_hook;

	prev_shmem_request_hook = shmem_request_hook;
	shmem_request_hook = timescaledb_shmem_request_hook;

	/* Install the ProcessUtility shim (see loader_process_utility). */
	prev_ProcessUtility_hook = ProcessUtility_hook;
	ProcessUtility_hook = loader_process_utility;
}

inline static void
do_load(TsExtension *const ext)
{
	char *version = extension_version(ext->name);
	char soname[MAX_SO_NAME_LEN];
	post_parse_analyze_hook_type old_hook;
	ProcessUtility_hook_type saved_pu_hook = NULL;
	bool capture_pu_hook = false;

	/*
	 * soversion stays set across a failed attempt. A different catalog
	 * version (ALTER EXTENSION UPDATE between statements) must still FATAL
	 * rather than map a second .so. The same version with an unfinished
	 * load is retried.
	 */
	if (extension_is_loaded(ext))
	{
		if (strcmp(ext->soversion, version) != 0)
		{
			ereport(FATAL,
					(errcode(ERRCODE_DUPLICATE_OBJECT),
					 errmsg("\"%s\" already loaded with a different version", ext->name),
					 errdetail("The new version is \"%s\", this session is using version \"%s\". "
							   "The session will be restarted.",
							   version,
							   ext->soversion)));
		}
		if (ext->load_complete)
		{
			return;
		}
	}
	else
	{
		strlcpy(ext->soversion, version, MAX_VERSION_LEN);
	}

	snprintf(soname, MAX_SO_NAME_LEN, "%s%s-%s", TS_LIBDIR, ext->name, version);

	/*
	 * In a parallel worker, we're not responsible for loading libraries, it's
	 * handled by the parallel worker infrastructure which restores the
	 * library state.
	 */
	if (CalledInParallelWorker())
	{
		ext->load_complete = true;
		return;
	}

	/*
	 * Save and restore post_parse_analyze_hook around the load so that
	 * loading the versioned extension cannot modify our hook chain.
	 */
	old_hook = post_parse_analyze_hook;
	post_parse_analyze_hook = NULL;

	/*
	 * Capture the versioned handler (reverse of the post_parse_analyze save above):
	 * load with the head pointed at our preload-time predecessor so the extension
	 * chains to the right tail, stash its handler in the shim slot, restore the
	 * saved head. Later-preloaded hooks thus stay ahead of TimescaleDB. Main
	 * extension only; OSM/lake keep the classic behavior.
	 */
	capture_pu_hook = (strcmp(ext->name, EXTENSION_NAME) == 0);
	if (capture_pu_hook)
	{
		saved_pu_hook = ProcessUtility_hook;
		ProcessUtility_hook = prev_ProcessUtility_hook;
	}

	PG_TRY();
	{
		PGFunction ts_post_load_init =
			load_external_function(soname, POST_LOAD_INIT_FN, false, NULL);
		/*
		 * Capture now so later loads (e.g., TSL below) aren't mistaken for the
		 * versioned handler. If the head is unchanged the library was already
		 * loaded uncontrolled; leave the shim unset rather than capture wrong.
		 */
		if (capture_pu_hook && ProcessUtility_hook != prev_ProcessUtility_hook)
		{
			versioned_ProcessUtility_hook = ProcessUtility_hook;
		}
		if (ts_post_load_init != NULL)
		{
			DirectFunctionCall1(ts_post_load_init, CharGetDatum(0));
		}
	}
	PG_CATCH();
	{
		/* soversion stays set; load_complete remains false so the next statement retries. */
		post_parse_analyze_hook = old_hook;
		if (capture_pu_hook)
		{
			/*
			 * Keep a handler installed before the failure reachable via the
			 * shim. A retry does not call _PG_init again once Postgres has
			 * the library on its loader list. Skip if TRY already captured;
			 * never capture anything installed later.
			 */
			if (versioned_ProcessUtility_hook == NULL &&
				ProcessUtility_hook != prev_ProcessUtility_hook)
			{
				versioned_ProcessUtility_hook = ProcessUtility_hook;
			}
			ProcessUtility_hook = saved_pu_hook;
		}
		PG_RE_THROW();
	}
	PG_END_TRY();

	/* The versioned extension must not install a post_parse_analyze_hook:
	 * the loader would silently drop it when restoring old_hook below. */
	Assert(post_parse_analyze_hook == NULL);
	post_parse_analyze_hook = old_hook;

	if (capture_pu_hook)
	{
		ProcessUtility_hook = saved_pu_hook;
	}

	ext->load_complete = true;
}

inline static void
extension_check(TsExtension *const ext)
{
	switch (extension_current_state(ext->name, ext->schema_name, ext->table_name))
	{
		case EXTENSION_STATE_TRANSITIONING:
			/*
			 * Always load as soon as the extension is transitioning. This is
			 * necessary so that the extension is loaded before any CREATE
			 * FUNCTION calls trigger an uncontrolled load of the .so.
			 */
		case EXTENSION_STATE_CREATED:
			do_load(ext);
			return;
		case EXTENSION_STATE_UNKNOWN:
		case EXTENSION_STATE_NOT_INSTALLED:
			return;
	}
}

extern void
ts_loader_extension_check(void)
{
	for (size_t i = 0; i < sizeof(extensions) / sizeof(TsExtension); ++i)
	{
		extension_check(&extensions[i]);
	}
}
