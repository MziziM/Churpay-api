export async function enqueueEventRefund(t, { churchId, eventId, registrationId, memberPk, intent }) {
  if (!intent?.id) return null;
  const amount = Number(intent.amountGross || intent.amount || 0);
  if (!Number.isFinite(amount) || amount <= 0) throw new Error("Invalid ticket refund amount.");
  const request = await t.one(
    `insert into church_event_refund_requests(church_id,event_id,registration_id,member_pk,payment_intent_id,amount)
    values($1,$2,$3,$4,$5,$6) on conflict(payment_intent_id) do update set payment_intent_id=excluded.payment_intent_id returning *`,
    [churchId, eventId, registrationId, memberPk, intent.id, amount]
  );
  await t.none(
    "update payment_intents set metadata=coalesce(metadata,'{}'::jsonb)||jsonb_build_object('eventTicketRefund',$2::jsonb),updated_at=now() where id=$1",
    [
      intent.id,
      JSON.stringify({ requestId: request.id, status: request.status, requestedAt: request.requested_at, amount }),
    ]
  );
  return request;
}

export function createEventRefundProcessor({ db, getGateway }) {
  return async function processEventRefund(requestId, churchId, actorId = null) {
    // A claim is committed before the external call. Uncertain attempts are never
    // automatically resubmitted: the provider must be reconciled first.
    const claimed = await db.tx(async (t) => {
      const row = await t.oneOrNone(
        "update church_event_refund_requests set status='SUBMITTING',started_at=now(),updated_at=now() where id=$1 and church_id=$2 and status='REQUESTED' returning *",
        [requestId, churchId]
      );
      if (row)
        await t.none(
          "insert into church_workflow_audit(church_id,actor_id,action,entity_id,details)values($1,$2,'EVENT_REFUND_STARTED',$3,$4::jsonb)",
          [
            churchId,
            actorId,
            row.id,
            JSON.stringify({ paymentIntentId: row.payment_intent_id, amount: Number(row.amount) }),
          ]
        );
      return row;
    });
    if (!claimed)
      return db.oneOrNone("select * from church_event_refund_requests where id=$1 and church_id=$2", [
        requestId,
        churchId,
      ]);
    let result,
      status,
      failure = null;
    try {
      const intent = await db.one("select m_payment_id,provider from payment_intents where id=$1 and church_id=$2", [
        claimed.payment_intent_id,
        churchId,
      ]);
      const gateway = await getGateway(churchId);
      if (String(gateway.provider || "").toLowerCase() !== String(intent.provider || "").toLowerCase())
        throw new Error(
          "The church gateway differs from the original payment provider. Reconcile this refund with the original provider."
        );
      result = await gateway.refund({
        transaction: intent.m_payment_id,
        amount: Number(claimed.amount),
        currency: "ZAR",
        reason: "Event registration cancelled",
        merchantNote: "Churpay refund " + claimed.id,
        customerNote: "Event registration cancelled",
      });
      status =
        result?.ok === true
          ? ["processed", "completed", "success", "succeeded"].includes(String(result.status).toLowerCase())
            ? "COMPLETED"
            : "SUBMITTED"
          : "NEEDS_REVIEW";
      if (status === "NEEDS_REVIEW") failure = "The provider did not confirm acceptance. Reconcile before retrying.";
    } catch (error) {
      status = "NEEDS_REVIEW";
      failure = String(error.message || "Provider outcome is unknown.").slice(0, 1000);
    }
    // If this save fails after provider acceptance, SUBMITTING remains visible;
    // retrying the endpoint cannot create a second provider refund.
    return db.tx(async (t) => {
      const saved = await t.one(
        "update church_event_refund_requests set status=$3,provider_reference=$4,provider_result=$5::jsonb,failure_reason=$6,updated_at=now() where id=$1 and church_id=$2 returning *",
        [
          claimed.id,
          churchId,
          status,
          result?.refundReference || result?.refundId || null,
          JSON.stringify(result || {}),
          failure,
        ]
      );
      await t.none(
        "update payment_intents set metadata=coalesce(metadata,'{}'::jsonb)||jsonb_build_object('eventTicketRefund',$2::jsonb),updated_at=now() where id=$1",
        [
          claimed.payment_intent_id,
          JSON.stringify({
            requestId: saved.id,
            status: saved.status,
            requestedAt: saved.requested_at,
            amount: Number(saved.amount),
            refundReference: saved.provider_reference,
          }),
        ]
      );
      await t.none(
        "insert into church_workflow_audit(church_id,actor_id,action,entity_id,details)values($1,$2,'EVENT_REFUND_RESULT',$3,$4::jsonb)",
        [
          churchId,
          actorId,
          saved.id,
          JSON.stringify({ status: saved.status, paymentIntentId: saved.payment_intent_id }),
        ]
      );
      return saved;
    });
  };
}
