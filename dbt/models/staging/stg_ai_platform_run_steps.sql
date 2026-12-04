-- Every step of every run, typed. `payload` passes through whole, as JSON text, and is
-- never parsed here or downstream: a tool result can be hundreds of megabytes, more
-- than DuckDB can parse inside the build's memory cap. The tool fields come from the
-- landing, which reads them out of the already-decoded payload (parsing/derived.py).
-- They are filled in on tool_call steps; the other step types rarely carry them.

with source as (

    select * from {{ source('raw', 'platform_run_steps') }}

)

select
    dt                                          as partition_date,
    id                                           as run_step_id,
    run_id,
    sequence,
    nullif(type, '')                            as step_type,
    nullif(title, '')                           as step_title,
    nullif(description, '')                     as step_description,
    payload,
    occurred_at,

    tool_name                                   as payload_tool_name,
    server_alias                                as payload_server_alias,
    call_status                                 as payload_status,
    error_message                               as payload_error,
    arguments_json                              as payload_arguments_json,
    result_json                                 as payload_result_json,
    duration_ms                                 as payload_duration_ms,
    -- Which values were over 1 MiB, kept whole in the lake and cut to a preview here.
    oversized

from source
