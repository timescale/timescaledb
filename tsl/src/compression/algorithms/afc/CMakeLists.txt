set(SOURCES
    ${CMAKE_CURRENT_SOURCE_DIR}/afc_analyze_double.c
    ${CMAKE_CURRENT_SOURCE_DIR}/afc_analyze_float.c
    ${CMAKE_CURRENT_SOURCE_DIR}/afc_blocks.c
    ${CMAKE_CURRENT_SOURCE_DIR}/afc_bulk_decompress.c
    ${CMAKE_CURRENT_SOURCE_DIR}/afc_ef_array.c
    ${CMAKE_CURRENT_SOURCE_DIR}/afc_iter_decompress.c
    ${CMAKE_CURRENT_SOURCE_DIR}/afc_send_recv.c)
target_sources(${TSL_LIBRARY_NAME} PRIVATE ${SOURCES})
