// Reconciliation matcher (prototype) — Claude proposes statement→record matches; a human confirms.
//
// Bank statement lines arrive with messy references ("FNB OB PMT THANDI N", "BLDNG FND").
// This module asks Claude to map each unmatched line to the most likely Churpay record:
//   - a posted/expected giving transaction   -> matched_transaction_id
//   - a counted cash deposit                  -> matched_cash_deposit_id
//   - a recorded expense                      -> matched_expense_id
// (mirrors migrations/20260619_1100__statement_reconciliation_links.sql)
//
// SAFETY: output is a PROPOSAL only. Nothing here writes to the ledger or sets matched_*_id.
// Every match carries a `decision` and `confidence`; the caller surfaces it for human approval
// in the existing reconciliation drawer. Claude never moves money or posts a match by itself.

import Anthropic from '@anthropic-ai/sdk';

const MODEL = 'claude-opus-4-8';
const client = new Anthropic(); // reads ANTHROPIC_API_KEY from env

// Structured-output schema. Strict JSON schema: every property required,
// additionalProperties:false, no numeric/length constraints (unsupported).
const MATCH_SCHEMA = {
  type: 'object',
  additionalProperties: false,
  required: ['matches'],
  properties: {
    matches: {
      type: 'array',
      items: {
        type: 'object',
        additionalProperties: false,
        required: ['rowId', 'matchType', 'matchId', 'giver', 'fund', 'confidence', 'decision', 'reason'],
        properties: {
          rowId: { type: 'string', description: 'The statement row id this proposal is for.' },
          matchType: {
            type: 'string',
            enum: ['transaction', 'cash_deposit', 'expense', 'none'],
            description: 'Which record kind this line maps to, or "none" if nothing fits.',
          },
          matchId: { type: 'string', description: 'Id of the matched candidate record, or "" when matchType is none.' },
          giver: { type: 'string', description: 'Best-guess giver/payee name for display, or "" if unknown.' },
          fund: { type: 'string', description: 'Best-guess fund/category if inferable, else "".' },
          confidence: { type: 'number', description: 'Match confidence from 0.0 (guess) to 1.0 (certain).' },
          decision: {
            type: 'string',
            enum: ['auto_suggest', 'needs_review', 'no_match'],
            description:
              'auto_suggest = strong single match a human can approve in one click; needs_review = plausible but ambiguous; no_match = nothing fits.',
          },
          reason: { type: 'string', description: 'One short sentence a treasurer can read explaining the match.' },
        },
      },
    },
  },
};

const SYSTEM = [
  'You are a reconciliation assistant for Churpay, a South African church giving platform.',
  'You match unreconciled bank-statement lines to existing church records.',
  'South African context: references are often surnames/initials, fund nicknames (TITHE, BLDNG, MISSIONS),',
  'and bank prefixes (FNB OB PMT, CAPITEC EFT, ABSA CASH DEP, NEDBANK PMT) that are noise — ignore the prefix.',
  'Match on amount first, then name/reference similarity, then date proximity.',
  'Rules:',
  '- Only return matchType other than "none" when a concrete candidate id supports it.',
  '- A debit that looks like a purchase (groceries, retail) is not giving; map to an expense candidate or "none".',
  '- Use decision="auto_suggest" only for a single clearly-best candidate (amount equals and name/ref agree).',
  '- Use decision="needs_review" when two candidates are close or the reference is opaque (e.g. "REF 84321").',
  '- Never invent ids. matchId must be one of the provided candidate ids, or "" for none.',
  'You propose; a human approves. Do not assert a match is final.',
].join('\n');

/**
 * Ask Claude to propose matches for a batch of unreconciled statement rows.
 *
 * @param {Object}   input
 * @param {Array}    input.rows         [{ id, date, description, reference, amount }]
 * @param {Object}   input.candidates   { transactions:[{id,giver,reference,amount,date,fund}],
 *                                         cashDeposits:[{id,label,amount,date}],
 *                                         expenses:[{id,payee,amount,date,category}] }
 * @returns {Promise<{matches:Array}>}  schema-validated proposals
 */
export async function matchStatementRows({ rows, candidates }) {
  if (!Array.isArray(rows) || rows.length === 0) return { matches: [] };

  const resp = await client.messages.create({
    model: MODEL,
    max_tokens: 8000,
    output_config: {
      // medium effort keeps the matcher fast/cheap; bump to high for gnarly statements.
      effort: 'medium',
      format: { type: 'json_schema', name: 'reconciliation_matches', schema: MATCH_SCHEMA },
    },
    system: [
      { type: 'text', text: SYSTEM },
      // Cache the candidate set: it's the bulk of the prompt and stable across a run,
      // so re-batching the same statement bills the candidates at ~10% input cost.
      {
        type: 'text',
        text: 'CANDIDATE RECORDS (match against these only):\n' + JSON.stringify(candidates),
        cache_control: { type: 'ephemeral' },
      },
    ],
    messages: [
      {
        role: 'user',
        content:
          'Propose one match per statement row. Return every rowId exactly once.\n\nSTATEMENT ROWS:\n' +
          JSON.stringify(rows),
      },
    ],
  });

  if (resp.stop_reason === 'refusal') {
    throw new Error('Model declined to produce matches (refusal).');
  }

  const text = resp.content.filter((b) => b.type === 'text').map((b) => b.text).join('');
  return JSON.parse(text);
}

export { MATCH_SCHEMA, MODEL };
