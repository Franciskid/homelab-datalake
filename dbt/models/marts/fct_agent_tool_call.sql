-- One row per tool call an agent run made. run_steps carries every kind of step --
-- reasoning, approval requests, tool calls -- and this mart is the tool_call slice of
-- it, which is the one a spend or an activity question actually wants: "how many
-- times did an agent call export_workbook today" has no answer in litellm_spend,
-- because a tool call is not a gateway call.
--
-- **The field extraction is best-effort, and says so rather than pretending
-- otherwise.** `payload` is the application's own internal shape for a step, not a
-- documented contract this pipeline was given, and its exact keys were not verified
-- against a live sample when this model was written. `json_extract_string` returns
-- null for a path that is not there rather than raising, so an unrecognised shape
-- costs a run of null columns, not a broken build -- and `tool_name` falls back to
-- the step's own `title`, which is populated regardless of payload shape.

-- **Nothing here parses `payload`.** The fields are read out of it as the row lands
-- (parsing/derived.py, the same rules the json_extract calls here used). From 1 to 4
-- Dec 2026 this model parsed each payload ten times; one 32.5 MB query_dataset result
-- ran the 2 GB build out of memory every hour, and a single parse fails past about
-- 120 MB. A payload of any size is now only carried, never parsed.

select
    run_step_id                                 as tool_call_key,
    partition_date,
    occurred_at,
    date_trunc('hour', occurred_at)             as occurred_hour,

    run_id,
    sequence,

    coalesce(payload_tool_name, step_title)     as tool_name,
    payload_server_alias                        as server_alias,
    payload_arguments_json                      as arguments_json,
    payload_result_json                         as result_json,
    coalesce(
        payload_status,
        -- run_steps carries no status of its own; a step that has an occurred_at and
        -- no explicit failure marker in its payload is read as having completed.
        case when payload_error is not null then 'failed' else 'completed' end
    )                                            as call_status,
    payload_error                               as error_message,
    payload_duration_ms                         as duration_ms,

    step_title,
    step_description,
    payload,
    oversized

from {{ ref('stg_ai_platform_run_steps') }}
where step_type = 'tool_call'
