/* SPDX-License-Identifier: BSD-3-Clause */
/* Copyright (c) 2024, Unikraft GmbH.
 * Licensed under the BSD-3-Clause License (the "License").
 * You may not use this file except in compliance with the License.
 */

#include "postgres.h"
#include "fmgr.h"
#include "utils/elog.h"
#include "access/xact.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "tcop/utility.h"
#include "utils/wait_event.h"

#include <unistd.h>
#include <fcntl.h>

PG_MODULE_MAGIC;

static ExecutorRun_hook_type onExecutorRunPrev;
static void onExecutorRun(QueryDesc *queryDesc,
						  ScanDirection direction,
						  uint64 count,
						  bool execute_once);

static ExecutorFinish_hook_type onExecutorFinishPrev;
static void onExecutorFinish(QueryDesc *queryDesc);

static ProcessUtility_hook_type onProcessUtilityPrev;
static void onProcessUtility(PlannedStmt *pstmt, const char *queryString,
							 bool readOnlyTree, ProcessUtilityContext context,
							 ParamListInfo params, QueryEnvironment *queryEnv,
							 DestReceiver *dest, QueryCompletion *qc);

static shmem_startup_hook_type onShmemStartupPrev;
static void onShmemStartup(void);

static int disable_stz_fd = -1;

static void ctrlScaleToZero(int disable);
static int holds = 0;
static bool exit_callback_registered = false;

static bool commit_hold = false;
static void holdUntilTransactionEnd(void);
static void onTransactionEnd(XactEvent event, void *arg);

PGDLLEXPORT void releaseStartupHold(Datum arg);

void _PG_init(void);
void _PG_init(void)
{
	BackgroundWorker worker = {0};
	int err;
	int fd;

	fd = open("/uk/libukp/scale_to_zero_disable", O_WRONLY);
	if (fd == -1)
	{
		err = errno;
		ereport(WARNING, errmsg("Unable to open scale-to-zero control file: %d\n", err));
		return;
	}
	disable_stz_fd = fd;

	onExecutorRunPrev = ExecutorRun_hook;
	ExecutorRun_hook = onExecutorRun;
	onExecutorFinishPrev = ExecutorFinish_hook;
	ExecutorFinish_hook = onExecutorFinish;
	onProcessUtilityPrev = ProcessUtility_hook;
	ProcessUtility_hook = onProcessUtility;
	onShmemStartupPrev = shmem_startup_hook;
	shmem_startup_hook = onShmemStartup;
	RegisterXactCallback(onTransactionEnd, NULL);

	if (!process_shared_preload_libraries_in_progress)
		return;

	worker.bgw_flags = BGWORKER_SHMEM_ACCESS;
	worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
	worker.bgw_restart_time = 1;
	strlcpy(worker.bgw_library_name, "pg_ukc_scaletozero", MAXPGPATH);
	strlcpy(worker.bgw_function_name, "releaseStartupHold", BGW_MAXLEN);
	strlcpy(worker.bgw_name, "scale-to-zero startup hold", BGW_MAXLEN);
	strlcpy(worker.bgw_type, "scale-to-zero startup hold", BGW_MAXLEN);
	RegisterBackgroundWorker(&worker);
}

void _PG_fini(void);
void _PG_fini(void)
{
	if (disable_stz_fd == -1)
		return;

	ExecutorRun_hook = onExecutorRunPrev;
	ExecutorFinish_hook = onExecutorFinishPrev;
	ProcessUtility_hook = onProcessUtilityPrev;
	shmem_startup_hook = onShmemStartupPrev;

	close(disable_stz_fd);
	disable_stz_fd = -1;
}

/* A fatal error ends the backend and does not run PG_FINALLY. The count in the
 * control file belongs to the VM, so a hold that stays keeps the VM awake until
 * the next restart.
 */
static void releaseHoldsOnExit(int code, Datum arg)
{
	while (holds > 0)
		ctrlScaleToZero(0);
}

static void ctrlScaleToZero(int disable)
{
	ssize_t res;
	int err;

	if (disable_stz_fd == -1)
		return;

	if (disable && !exit_callback_registered)
	{
		on_proc_exit(releaseHoldsOnExit, 0);
		exit_callback_registered = true;
	}
	holds += (disable) ? 1 : -1;

	res = write(disable_stz_fd, (disable) ? "+" : "-", 1);
	if (res == -1)
	{
		err = errno;
		ereport(WARNING, errmsg("Unable to write into scale-to-zero control file: %d\n", err));
	}
}

/* Deferred triggers and the WAL flush run in the commit, after the last hook of
 * the statement returns. This hold stays until the transaction ends.
 */
static void holdUntilTransactionEnd(void)
{
	if (commit_hold)
		return;

	ctrlScaleToZero(1);
	commit_hold = true;
}

static void onTransactionEnd(XactEvent event, void *arg)
{
	if (!commit_hold)
		return;

	switch (event)
	{
		case XACT_EVENT_COMMIT:
		case XACT_EVENT_PARALLEL_COMMIT:
		case XACT_EVENT_ABORT:
		case XACT_EVENT_PARALLEL_ABORT:
		case XACT_EVENT_PREPARE:
			commit_hold = false;
			ctrlScaleToZero(0);
			break;
		default:
			break;
	}
}

static void onExecutorRun(QueryDesc *queryDesc,
						  ScanDirection direction,
						  uint64 count,
						  bool execute_once)
{

	ctrlScaleToZero(1);

	PG_TRY();
	{
		if (onExecutorRunPrev) {
			(*onExecutorRunPrev)(queryDesc, direction, count,
								 execute_once);
		} else {
			standard_ExecutorRun(queryDesc, direction, count,
								 execute_once);
		}
	}
	PG_FINALLY();
	{
		ctrlScaleToZero(0);
	}
	PG_END_TRY();
}

/* AFTER triggers and foreign key checks run here, not in ExecutorRun. */
static void onExecutorFinish(QueryDesc *queryDesc)
{
	/* Outside a transaction block, the statement commits on its own. */
	if (!IsTransactionBlock())
		holdUntilTransactionEnd();

	ctrlScaleToZero(1);

	PG_TRY();
	{
		if (onExecutorFinishPrev)
			(*onExecutorFinishPrev)(queryDesc);
		else
			standard_ExecutorFinish(queryDesc);
	}
	PG_FINALLY();
	{
		ctrlScaleToZero(0);
	}
	PG_END_TRY();
}

/* CREATE INDEX, VACUUM, COPY, and other utility commands do not use the
 * executor. BEGIN does no work, so it needs no hold.
 */
static void onProcessUtility(PlannedStmt *pstmt, const char *queryString,
							 bool readOnlyTree, ProcessUtilityContext context,
							 ParamListInfo params, QueryEnvironment *queryEnv,
							 DestReceiver *dest, QueryCompletion *qc)
{
	bool hold = !IsA(pstmt->utilityStmt, TransactionStmt);

	if (!hold)
	{
		TransactionStmtKind kind = ((TransactionStmt *) pstmt->utilityStmt)->kind;

		if (IsTransactionState() &&
			(kind == TRANS_STMT_COMMIT || kind == TRANS_STMT_PREPARE))
			holdUntilTransactionEnd();
	}
	else if (!IsTransactionBlock())
		holdUntilTransactionEnd();

	if (hold)
		ctrlScaleToZero(1);

	PG_TRY();
	{
		if (onProcessUtilityPrev)
			(*onProcessUtilityPrev)(pstmt, queryString, readOnlyTree, context,
									params, queryEnv, dest, qc);
		else
			standard_ProcessUtility(pstmt, queryString, readOnlyTree, context,
									params, queryEnv, dest, qc);
	}
	PG_FINALLY();
	{
		if (hold)
			ctrlScaleToZero(0);
	}
	PG_END_TRY();
}

/* If a backend crashes, it does not release its holds. Postgres then ends all
 * backends and makes its shared memory again, so no hold is valid here. The new
 * hold keeps the VM awake during crash recovery, which makes no network traffic.
 */
static void onShmemStartup(void)
{
	if (onShmemStartupPrev)
		(*onShmemStartupPrev)();

	if (write(disable_stz_fd, (IsPostmasterEnvironment) ? "=1" : "=0", 2) == -1)
		ereport(WARNING, errmsg("Unable to reset scale-to-zero control file: %m"));
}

/* Postgres starts this worker when the recovery ends. The worker then stays,
 * because Postgres does not start a worker again that exits without an error,
 * and the next crash recovery needs it.
 */
void releaseStartupHold(Datum arg)
{
	pqsignal(SIGTERM, SignalHandlerForShutdownRequest);
	BackgroundWorkerUnblockSignals();

	if (write(disable_stz_fd, "-", 1) == -1)
		ereport(WARNING, errmsg("Unable to write into scale-to-zero control file: %m"));

	while (!ShutdownRequestPending)
	{
		WaitLatch(MyLatch, WL_LATCH_SET | WL_EXIT_ON_PM_DEATH, -1, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
	}
}
