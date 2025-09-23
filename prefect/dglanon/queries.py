"""SQL query templates for dbt GDPR anonymization tasks."""

# --------------------------------------------------------------------------------------
# LOG TABLE
# --------------------------------------------------------------------------------------
ANON_LOG_TABLE = """
CREATE TABLE {log_table_name} (
    _cancellation_sk string,
    _cancellation_version_start timestamp_ltz,
    country_cd string,
    unified_customer_id string,
    _customer_sk string,
    anonymization_ts timestamp_ltz,
    table_name string
)
"""
# --------------------------------------------------------------------------------------
# STANDARD QUERIES
# --------------------------------------------------------------------------------------

CANCELLATION_SNAPSHOT = """
create or replace table {snapshot_table} as
select
    _customer_sk,
    _cancellation_sk,
    country_cd,
    unified_customer_id,
    _cancellation_version_start
from (
    select
        _customer_sk,
        _cancellation_sk,
        country_cd,
        unified_customer_id,
        _version_start as _cancellation_version_start
    from {core_table}
    where cancellation_status = 'DUE'
      and cancellation_type = 'CANCEL_COMPLETE'
      {sampling_filter}
    qualify
        row_number() over (
            partition by _customer_sk order by _version_start desc
        ) = 1
);
"""

CREATE_ANONYMIZED_RECORDS = """
create temporary table {anon_table_name} as
with cancellation as (
    select
        _customer_sk
        , _cancellation_sk
        , country_cd
        , unified_customer_id
        , _cancellation_version_start
    from {cancellation_table} l
)
-- Note that anonymization rules can involve any other field that is not anonymized!
, source_fields as (
    select distinct {source_field_names}, l.*
    from {source_table_name} a
    inner join cancellation l
    on {cancellation_join_condition}
)
, anonymized_records as (
    select {anonymized_fields}
        , {auxiliary_fields}
        , current_timestamp() as anonymization_ts
    from source_fields
)
select * from anonymized_records
;
"""

ANONYMIZATION_UPDATE = """
update {source_table_name} s
set {update_fields}
from {anon_table_name} a
where {update_condition}
;
"""

ANONYMIZATION_LOG_APPEND = """
INSERT INTO {log_table_name} (
    _cancellation_sk,
    _cancellation_version_start,
    country_cd,
    unified_customer_id,
    _customer_sk,
    anonymization_ts,
    table_name
)
SELECT
    _cancellation_sk,
    _cancellation_version_start,
    country_cd,
    unified_customer_id,
    _customer_sk,
    anonymization_ts,
    '{source_table_name}'
FROM {anon_table_name}
;
"""

# --------------------------------------------------------------------------------------
# CUSTOM QUERIES
# --------------------------------------------------------------------------------------
CREATE_ANONYMIZED_RECORDS__DL_ASB__CARD = """
create temporary table {anon_table_name} as
with cancellation as (
    select
        _customer_sk
        , _cancellation_sk
        , country_cd
        , unified_customer_id
        , _cancellation_version_start
    from {cancellation_table} l
)
, card_source as (
    select *
    from {source_table_name}
)
, card_sample as (
    select *
           , record_content:Data.Customer.DataCloudId::string cdc_uid
           -- Used to reconstitute the arrays
           , row_number() over (order by (select null)) as id
    from card_source
)
, history as (
    select
         id
         , country
         , pan
         , record_content
         , cdc_uid
         , _version_start
         , h.index as history_index
         , h.value as history
         , h.value:Customer.DataCloudId::string as history_cdc_uid
    from card_sample
         , lateral flatten(input => record_content:Data.History) h
)
, history_anon as (
    select
        id
        , country
        , pan
        , record_content
        , _version_start
        , cdc_uid
        , history_index
        , parse_json(
            regexp_replace(
                history::string,
                '([a-zA-Z0-9._%+-]+)(@[a-zA-Z0-9.-]+\\\\.)([a-zA-Z]{{2,}})',
                history_cdc_uid || '@anon.douglas.' || lower(country::string),
                1,
                0
            )
        ) as h
        , case
            -- Only anonymize if we can join the cancellations
            when c._customer_sk is not null
            then
                object_construct_keep_null(
                    'AcquiredStore', h:AcquiredStore::string,
                    'Address', object_construct_keep_null(
                        'AdditionalAddress', case
                            when
                                coalesce(h:Address.AdditionalAddress::string, '') != ''
                                and h:Address.AdditionalAddress::string != 'anonymized'
                            then 'anonymized'
                        end,
                        'ApplicationFormId', h:Address.ApplicationFormId::string,
                        'BuildingNumber',
                        case
                            when
                                coalesce(h:Address.BuildingNumber::string, '') != ''
                                and h:Address.BuildingNumber::string !=
                                    regexp_replace(regexp_replace(
                                        h:Address.BuildingNumber::string, '[0-9]', '9'
                                    ), '[a-zA-Z]', 'x')
                            then
                                regexp_replace(regexp_replace(
                                    h:Address.BuildingNumber::string, '[0-9]', '9'
                                ), '[a-zA-Z]', 'x')
                        end,
                        'City', case
                            when
                                coalesce(h:Address.City::string, '') != ''
                                and h:Address.City::string != 'anonymized'
                            then 'anonymized'
                        end,
                        'CountryCode',
                        case
                            when
                                coalesce(h:Address.CountryCode::string, '') != ''
                                and h:Address.CountryCode::string !=
                                    regexp_replace(regexp_replace(
                                        h:Address.CountryCode::string, '[0-9]', '9'
                                    ), '[a-zA-Z]', 'x')
                            then
                                regexp_replace(regexp_replace(
                                    h:Address.CountryCode::string, '[0-9]', '9'
                                ), '[a-zA-Z]', 'x')
                        end,
                        'HouseNumber',
                        case
                            when
                                coalesce(h:Address.HouseNumber::string, '') != ''
                                and h:Address.HouseNumber::string !=
                                    regexp_replace(regexp_replace(
                                        h:Address.HouseNumber::string, '[0-9]', '9'
                                    ), '[a-zA-Z]', 'x')
                            then
                                regexp_replace(regexp_replace(
                                    h:Address.HouseNumber::string, '[0-9]', '9'
                                ), '[a-zA-Z]', 'x')
                        end,
                        'PartnerId', h:Address.PartnerId::string,
                        'StreetName', case
                            when
                                coalesce(h:Address.StreetName::string, '') != ''
                                and h:Address.StreetName::string != 'anonymized'
                            then 'anonymized'
                        end,
                        'ZipCode', h:Address.ZipCode::string
                    ),
                    'Attributes', h:Attributes::object,
                    'Customer', h:Customer::object,
                    'ExpirationDate', h:ExpirationDate::string,
                    'LastChanged', h:LastChanged::object,
                    'Metadata', object_construct_keep_null(
                        'Birthdate', h:Metadata.Birthdate::string,
                        'CardSince', h:Metadata.CardSince::string,
                        'EmailAddress', h:Metadata.EmailAddress::string,
                        'FirstName', case
                            when
                                coalesce(h:Metadata.FirstName::string, '') != ''
                                and h:Metadata.FirstName::string != 'anonymized'
                            then 'anonymized'
                        end,
                        'LastName', case
                            when
                                coalesce(h:Metadata.LastName::string, '') != ''
                                and h:Metadata.LastName::string != 'anonymized'
                            then 'anonymized'
                        end,
                        'OpalIds', h:Metadata.OpalIds::object,
                        'SystemId', h:Metadata.SystemId::string,
                        'NameAdditive', case
                            when
                                coalesce(h:Metadata.NameAdditive::string, '') != ''
                                and h:Metadata.NameAdditive::string != 'anonymized'
                            then 'anonymized'
                        end,
                        'Salutation', case
                            when
                                coalesce(h:Metadata.Salutation::string, '') != ''
                                and h:Metadata.Salutation::string != 'anonymized'
                            then 'anonymized'
                        end,
                        'Title', case
                            when
                                coalesce(h:Metadata.Title::string, '') != ''
                                and h:Metadata.Title::string != 'anonymized'
                            then 'anonymized'
                        end
                     ),
                    'Pan', h:Pan::string,
                    'RangeId', h:RangeId::string,
                    'Status', h:Status::object,
                    'ValidFrom', h:ValidFrom::string
                )
            else history
        end as history
        , unified_customer_id
        , case
            when unified_customer_id is not null
            then
                case when unified_customer_id = cdc_uid then true else false end
            else
                null
        end anonymize_all
        , c._cancellation_version_start
        , c._cancellation_sk
        , country as country_cd
        , c._customer_sk
        , current_timestamp() as anonymization_ts
    from history h
    left join cancellation c
    on h.country = c.country_cd and h.history_cdc_uid = c.unified_customer_id
)
, history_arrays as (
    select
        id
        , max(country) country
        , max(pan) pan
        , max(record_content) record_content
        , max(_version_start) _version_start
        , array_agg(history) within group (order by history_index) as history
        , max(unified_customer_id) unified_customer_id
        , max(anonymize_all) anonymize_all
        , max(_cancellation_version_start) _cancellation_version_start
        , max(_cancellation_sk) _cancellation_sk
        , max(country_cd) country_cd
        , max(_customer_sk) _customer_sk
        , max(anonymization_ts) anonymization_ts
    from history_anon
    where anonymize_all is not null
    group by id
)
, anon_card as (
    select
        country
        , pan
        , _version_start
        , record_content as record_content_original
        , history
        , case
            when anonymize_all = true
            then
                object_insert(
                    record_content,
                    'Data',
                    object_construct_keep_null(
                        'AcquiredStore', record_content:Data.AcquiredStore::string,
                        'Address', object_construct_keep_null(
                            'AdditionalAddress',
                            case
                                when
                                    coalesce(
                                        record_content:Data.Address.AdditionalAddress::string,
                                        ''
                                    ) != ''
                                and record_content:Data.Address.AdditionalAddress::string != 'anonymized'
                                then 'anonymized'
                            end,
                            'ApplicationFormId', record_content:Data.Address.ApplicationFormId::string,
                            'BuildingNumber',
                            case
                                when
                                    coalesce(
                                        record_content:Data.Address.BuildingNumber::string,
                                        ''
                                    ) != ''
                                and record_content:Data.Address.BuildingNumber::string !=
                                    regexp_replace(regexp_replace(
                                        record_content:Data.Address.BuildingNumber::string,
                                        '[0-9]', '9'
                                    ), '[a-zA-Z]', 'x')
                                then
                                    regexp_replace(regexp_replace(
                                        record_content:Data.Address.BuildingNumber::string,
                                        '[0-9]', '9'
                                    ), '[a-zA-Z]', 'x')
                            end,
                            'City',
                            case
                                when
                                    coalesce(
                                        record_content:Data.Address.City::string,
                                        ''
                                    ) != ''
                                and record_content:Data.Address.City::string != 'anonymized'
                                then 'anonymized'
                            end,
                            'CountryCode',
                            case
                                when
                                    coalesce(
                                        record_content:Data.Address.CountryCode::string,
                                        ''
                                    ) != ''
                                and record_content:Data.Address.CountryCode::string !=
                                    regexp_replace(regexp_replace(
                                        record_content:Data.Address.CountryCode::string,
                                        '[0-9]', '9'
                                    ), '[a-zA-Z]', 'x')
                                then
                                    regexp_replace(regexp_replace(
                                        record_content:Data.Address.CountryCode::string,
                                        '[0-9]', '9'
                                    ), '[a-zA-Z]', 'x')
                            end,
                            'HouseNumber',
                            case
                                when
                                    coalesce(
                                        record_content:Data.Address.HouseNumber::string,
                                        ''
                                    ) != ''
                                and record_content:Data.Address.HouseNumber::string !=
                                    regexp_replace(regexp_replace(
                                        record_content:Data.Address.HouseNumber::string,
                                        '[0-9]', '9'
                                    ), '[a-zA-Z]', 'x')
                                then
                                    regexp_replace(regexp_replace(
                                        record_content:Data.Address.HouseNumber::string,
                                        '[0-9]', '9'
                                    ), '[a-zA-Z]', 'x')
                            end,
                            'PartnerId', record_content:Data.Address.PartnerId::string,
                            'StreetName',
                            case
                                when
                                    coalesce(
                                        record_content:Data.Address.StreetName::string,
                                        ''
                                    ) != ''
                                and record_content:Data.Address.StreetName::string != 'anonymized'
                                then 'anonymized'
                            end,
                            'ZipCode', record_content:Data.Address.ZipCode::string
                        ),
                        'Attributes', record_content:Data.Attributes::object,
                        'Customer', record_content:Data.Customer::object,
                        'ExpirationDate', record_content:Data.ExpirationDate::string,
                        'HasExtraHistoryDocuments', record_content:Data.HasExtraHistoryDocuments::string,
                        'History',
                        history,
                        'LastChanged', record_content:Data.LastChanged::object,
                        'Metadata', object_construct_keep_null(
                            'Birthdate', record_content:Data.Metadata.Birthdate::string,
                            'CardSince', record_content:Data.Metadata.CardSince::string,
                            'EmailAddress',
                            case
                                when
                                    coalesce(
                                        record_content:Data.Metadata.EmailAddress::string,
                                        ''
                                    ) != ''
                                and record_content:Data.Metadata.EmailAddress::string !=
                                    (
                                    record_content:Data.Customer.DataCloudId::string
                                    || '@anon.douglas.'
                                    || lower(record_content:Attributes.Country::string)
                                )
                                then
                                    record_content:Data.Customer.DataCloudId::string
                                    || '@anon.douglas.'
                                    || lower(record_content:Attributes.Country::string)
                            end,
                            'FirstName', case
                                when
                                    coalesce(
                                        record_content:Data.Metadata.FirstName::string,
                                        ''
                                    ) != ''
                                and record_content:Data.Metadata.FirstName::string != 'anonymized'
                                then 'anonymized'
                            end,
                            'LastName', case
                                when
                                    coalesce(
                                        record_content:Data.Metadata.LastName::string,
                                        ''
                                    ) != ''
                                and record_content:Data.Metadata.LastName::string != 'anonymized'
                                then 'anonymized'
                            end,
                            'OpalIds', record_content:Data.Metadata.OpalIds::object,
                            'SystemId', record_content:Data.Metadata.SystemId::string,
                            'NameAdditive',
                            case
                                when
                                    coalesce(
                                        record_content:Data.Metadata.NameAdditive::string,
                                        ''
                                    ) != ''
                                and record_content:Data.Metadata.NameAdditive::string != 'anonymized'
                                then 'anonymized'
                            end,
                            'Salutation', case
                                when
                                    coalesce(
                                        record_content:Data.Metadata.Salutation::string,
                                        ''
                                    ) != ''
                                and record_content:Data.Metadata.Salutation::string != 'anonymized'
                                then 'anonymized'
                            end,
                            'Title', case
                                when
                                    coalesce(
                                        record_content:Data.Metadata.Title::string,
                                        ''
                                    ) != ''
                                and record_content:Data.Metadata.Title::string != 'anonymized'
                                then 'anonymized'
                            end
                         ),
                        'Pan', record_content:Data.Pan::string,
                        'RangeId', record_content:Data.RangeId::string,
                        'Status', record_content:Data.Status::object,
                        'ValidFrom', record_content:Data.ValidFrom::string
                    ),
                    true
                )
            else
                record_content
        end as record_content
        , unified_customer_id
        , _cancellation_version_start
        , _cancellation_sk
        , country_cd
        , _customer_sk
        , anonymization_ts
    from history_arrays
)
select * from anon_card
;
""" # noqa: E501

UPDATE_ANONYMIZED_RECORDS__DL_ASB__CARD = """
update {source_table_name} s
set s.record_content = a.record_content
from {anon_table_name} a
where
    s.country = a.record_content:Attributes.Country::string
    and s.pan = a.record_content:Data.Pan::string
    and s._version_start = a._version_start
;
"""
