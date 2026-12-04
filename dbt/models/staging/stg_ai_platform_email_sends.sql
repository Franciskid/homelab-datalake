-- Every email the platform has sent or attempted to send, typed. `recipients` and
-- `attachments` stay as JSON text; recipient_count below is what a listing actually
-- wants to group or filter by without parsing them.

with source as (

    select * from {{ source('raw', 'platform_email_sends') }}

)

select
    dt                                          as partition_date,
    id                                           as email_send_id,
    owner_user_id,
    run_id,
    approval_id,
    template_script_id,
    template_version,
    nullif(subject, '')                         as subject,
    recipients,
    -- Counted as the row lands (parsing/derived.py): no model parses a platform JSON
    -- column. Zero for anything that is not an array, as before.
    coalesce(recipient_count, 0)                as recipient_count,
    attachments,
    coalesce(attachment_count, 0)               as attachment_count,
    coalesce(nullif(status, ''), 'unknown')     as status,
    nullif(failure_reason, '')                  as failure_reason,
    created_at

from source
