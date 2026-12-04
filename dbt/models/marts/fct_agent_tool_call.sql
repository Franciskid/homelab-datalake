-- One row per tool call an agent run made. run_steps carries every kind of step --
-- reasoning, approval requests, tool calls -- and this mart is the tool_call slice of
-- it, which is the one a spend or an activity question actually wants: "how many
-- times did an agent call export_workbook today" has no answer in litellm_spend,
-- because a tool call is not a gateway call.
--
-- **The field extraction below is best-effort, and says so rather than pretending
-- otherwise.** `payload` is the application's own internal shape for a step, not a
-- documented contract this pipeline was given, and its exact keys were not verified
-- against a live sample when this model was written. `json_extract_string` returns
-- null for a path that is not there rather than raising, so an unrecognised shape
-- costs a run of null columns, not a broken build -- and `tool_name` falls back to
-- the step's own `title`, which is populated regardless of payload shape.

-- **Each payload is parsed once.** One json_extract per column parsed it ten times, and
-- from 1 Dec 2026 that ran DuckDB out of memory every hour: one query_dataset call on
-- 30 Nov had saved a 32.5 MB result, and ten parses of it at once filled the 2 GB cap.
-- The list form of json_extract walks the document once and returns every path, in
-- order. Same rows and types as the old form (checked on the production warehouse).

with steps as (

    select
        s.*,
        json_extract_string(s.payload, [
            '$.tool_name', '$.tool',                         -- 1, 2
            '$.server_alias', '$.server', '$.mcp_server',    -- 3, 4, 5
            '$.status', '$.error'                            -- 6, 7
        ])                                              as f,
        json_extract(s.payload, ['$.arguments', '$.result', '$.duration_ms']) as j
    from {{ ref('stg_ai_platform_run_steps') }} s
    where s.step_type = 'tool_call'

)

select
    run_step_id                                 as tool_call_key,
    partition_date,
    occurred_at,
    date_trunc('hour', occurred_at)             as occurred_hour,

    run_id,
    sequence,

    coalesce(f[1], f[2], step_title)            as tool_name,
    coalesce(f[3], f[4], f[5])                  as server_alias,
    j[1]                                        as arguments_json,
    j[2]                                        as result_json,
    coalesce(
        f[6],
        -- run_steps carries no status of its own; a step that has an occurred_at and
        -- no explicit failure marker in its payload is read as having completed.
        case when f[7] is not null then 'failed' else 'completed' end
    )                                            as call_status,
    f[7]                                        as error_message,
    try_cast(j[3] as bigint)                    as duration_ms,

    step_title,
    step_description,
    payload

from steps
