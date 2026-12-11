"""``WorkflowGateway`` over a Temporal client.

Mapping of outcomes:

* ``report_issue`` starts ``maintenance-request/<request_id>`` with id reuse policy
  REJECT_DUPLICATE and conflict policy FAIL, so a second report with the same request id
  (retried agent tool call, repeated safety detection) never starts a second execution,
  whether the first is running or closed; it returns ``started=False``. (USE_EXISTING would
  also avoid a second execution, but the SDK's handle does not say whether it started one.)
* Updates use ``command_id`` as the Temporal update id, so a retried API call is applied
  once. A validator rejection, or a command sent to a request that has already closed, is
  a normal answer: ``CommandResult(accepted=False, message=...)``.
* ``NotFound`` for unknown request ids; ``CapabilityUnavailable`` when Temporal cannot be
  reached; ``ProviderError(ambiguous=True)`` when an update's outcome is unknown (retry
  with the same ``command_id`` is safe).
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from temporalio.client import (
    Client,
    WorkflowHandle,
    WorkflowQueryFailedError,
    WorkflowQueryRejectedError,
    WorkflowUpdateFailedError,
    WorkflowUpdateRPCTimeoutOrCancelledError,
)
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError, WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from relay.domain.errors import CapabilityUnavailable, NotFound, ProviderError
from relay.workflows.contracts import (
    QUERY_SNAPSHOT,
    SIGNAL_COMPLETION_REPORTED,
    SIGNAL_CONTRACTOR_RESPONSE,
    SIGNAL_SLOT_SELECTED,
    SIGNAL_TENANT_MESSAGE,
    SIGNAL_VERIFICATION_RESPONSE,
    TASK_QUEUE,
    UPDATE_ACKNOWLEDGE_EMERGENCY,
    UPDATE_ASSIGN_VENDOR,
    UPDATE_CANCEL,
    UPDATE_DECIDE_APPROVAL,
    UPDATE_RESCHEDULE,
    WORKFLOW_TYPE,
    ApprovalDecision,
    AssignVendorCommand,
    CancelCommand,
    CommandResult,
    CompletionReport,
    ContractorResponse,
    EmergencyAck,
    MaintenanceRequestInput,
    ReportOutcome,
    RequestSnapshot,
    RescheduleCommand,
    SlotSelection,
    TenantMessage,
    VerificationResponse,
    workflow_id_for,
)

_CAPABILITY = "workflows"
_UNAVAILABLE = {
    RPCStatusCode.UNAVAILABLE,
    RPCStatusCode.DEADLINE_EXCEEDED,
    RPCStatusCode.CANCELLED,
}


def _rpc_failure(exc: RPCError, request_id: str) -> Exception:
    if exc.status is RPCStatusCode.NOT_FOUND:
        return NotFound(f"maintenance request {request_id} not found")
    if exc.status in _UNAVAILABLE:
        return CapabilityUnavailable(_CAPABILITY, f"Temporal unreachable: {exc.message}")
    return ProviderError("temporal", exc.message, retryable=False, provider_code=exc.status.name)


class TemporalWorkflowGateway:
    def __init__(
        self,
        client: Client,
        *,
        task_queue: str = TASK_QUEUE,
        rpc_timeout: timedelta = timedelta(seconds=10),
    ) -> None:
        self._client = client
        self._task_queue = task_queue
        self._rpc_timeout = rpc_timeout

    def _handle(self, request_id: str) -> WorkflowHandle[Any, Any]:
        return self._client.get_workflow_handle(workflow_id_for(request_id))

    async def report_issue(self, request: MaintenanceRequestInput) -> ReportOutcome:
        workflow_id = workflow_id_for(request.request_id)
        try:
            await self._client.start_workflow(
                WORKFLOW_TYPE,
                request,
                id=workflow_id,
                task_queue=self._task_queue,
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                id_conflict_policy=WorkflowIDConflictPolicy.FAIL,
                rpc_timeout=self._rpc_timeout,
            )
        except WorkflowAlreadyStartedError:
            return ReportOutcome(request.request_id, workflow_id, started=False)
        except RPCError as exc:
            raise _rpc_failure(exc, request.request_id) from exc
        return ReportOutcome(request.request_id, workflow_id, started=True)

    async def _signal(self, request_id: str, name: str, payload: object) -> None:
        try:
            await self._handle(request_id).signal(name, payload, rpc_timeout=self._rpc_timeout)
        except RPCError as exc:
            raise _rpc_failure(exc, request_id) from exc

    async def tenant_message(self, request_id: str, message: TenantMessage) -> None:
        await self._signal(request_id, SIGNAL_TENANT_MESSAGE, message)

    async def contractor_response(self, request_id: str, response: ContractorResponse) -> None:
        await self._signal(request_id, SIGNAL_CONTRACTOR_RESPONSE, response)

    async def slot_selected(self, request_id: str, selection: SlotSelection) -> None:
        await self._signal(request_id, SIGNAL_SLOT_SELECTED, selection)

    async def completion_reported(self, request_id: str, report: CompletionReport) -> None:
        await self._signal(request_id, SIGNAL_COMPLETION_REPORTED, report)

    async def verification_response(self, request_id: str, response: VerificationResponse) -> None:
        await self._signal(request_id, SIGNAL_VERIFICATION_RESPONSE, response)

    async def _update(
        self, request_id: str, name: str, command_id: str, payload: object
    ) -> CommandResult:
        handle = self._handle(request_id)
        try:
            result: CommandResult = await handle.execute_update(
                name,
                payload,
                id=command_id,
                result_type=CommandResult,
                rpc_timeout=self._rpc_timeout,
            )
        except WorkflowUpdateFailedError as exc:
            cause = exc.cause
            message = cause.message if isinstance(cause, ApplicationError) else str(cause)
            return CommandResult(False, await self._stage_or_unknown(handle), message)
        except WorkflowUpdateRPCTimeoutOrCancelledError as exc:
            raise ProviderError(
                "temporal",
                f"outcome of command {command_id} unknown; retry with the same command id",
                retryable=True,
                ambiguous=True,
            ) from exc
        except RPCError as exc:
            if exc.status is RPCStatusCode.NOT_FOUND and await self._exists(handle):
                stage = await self._stage_or_unknown(handle)
                return CommandResult(False, stage, f"request is no longer active ({stage})")
            raise _rpc_failure(exc, request_id) from exc
        return result

    async def _exists(self, handle: WorkflowHandle[Any, Any]) -> bool:
        try:
            await handle.describe(rpc_timeout=self._rpc_timeout)
        except RPCError as exc:
            if exc.status is RPCStatusCode.NOT_FOUND:
                return False
            raise
        return True

    async def _stage_or_unknown(self, handle: WorkflowHandle[Any, Any]) -> str:
        try:
            snap: RequestSnapshot = await handle.query(
                QUERY_SNAPSHOT, result_type=RequestSnapshot, rpc_timeout=self._rpc_timeout
            )
        except (RPCError, WorkflowQueryFailedError, WorkflowQueryRejectedError):
            return "unknown"
        return snap.stage

    async def decide_approval(self, request_id: str, decision: ApprovalDecision) -> CommandResult:
        return await self._update(request_id, UPDATE_DECIDE_APPROVAL, decision.command_id, decision)

    async def acknowledge_emergency(self, request_id: str, ack: EmergencyAck) -> CommandResult:
        return await self._update(request_id, UPDATE_ACKNOWLEDGE_EMERGENCY, ack.command_id, ack)

    async def cancel(self, request_id: str, command: CancelCommand) -> CommandResult:
        return await self._update(request_id, UPDATE_CANCEL, command.command_id, command)

    async def reschedule(self, request_id: str, command: RescheduleCommand) -> CommandResult:
        return await self._update(request_id, UPDATE_RESCHEDULE, command.command_id, command)

    async def assign_vendor(self, request_id: str, command: AssignVendorCommand) -> CommandResult:
        return await self._update(request_id, UPDATE_ASSIGN_VENDOR, command.command_id, command)

    async def snapshot(self, request_id: str) -> RequestSnapshot:
        try:
            snap: RequestSnapshot = await self._handle(request_id).query(
                QUERY_SNAPSHOT, result_type=RequestSnapshot, rpc_timeout=self._rpc_timeout
            )
        except RPCError as exc:
            raise _rpc_failure(exc, request_id) from exc
        except (WorkflowQueryFailedError, WorkflowQueryRejectedError) as exc:
            raise ProviderError(
                "temporal", f"snapshot query failed: {exc}", retryable=True
            ) from exc
        return snap
