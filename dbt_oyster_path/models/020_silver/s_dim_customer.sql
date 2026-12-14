WITH distinct_versions AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY customer_id, m_valid_from_dttm
        ORDER BY COALESCE(m_valid_to_dttm, CAST('9999-12-31 00:00:00' AS DATETIME2(6))) DESC,
            m_update_at_dttm DESC, m_scd_id DESC, first_nm, last_nm
    ) AS duplicate_rank
    FROM {{ ref('ldh_oys_customer') }}
),
snapshot_records AS (
    SELECT
        customer_id,
        TRIM(first_nm) AS first_nm,
        TRIM(last_nm) AS last_nm,
        permanent_address,
        mailing_address,
        billing_address,
        CAST(m_valid_from_dttm AS DATETIME2(6)) AS snapshot_valid_from_ts,
        COALESCE(
            CAST(m_valid_to_dttm AS DATETIME2(6)),
            CAST('9999-12-31 00:00:00.000000' AS DATETIME2(6))
        ) AS valid_to_ts,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY m_valid_from_dttm ASC
        ) AS version_number
    FROM distinct_versions
    WHERE duplicate_rank = 1
),
customer_versions AS (
    SELECT
        customer_id,
        first_nm,
        last_nm,
        permanent_address AS snapshot_permanent_address,
        mailing_address AS snapshot_mailing_address,
        billing_address AS snapshot_billing_address,
        snapshot_valid_from_ts,
        CASE
            WHEN version_number = 1 THEN CAST('1900-01-01 00:00:00.000000' AS DATETIME2(6))
            ELSE snapshot_valid_from_ts
        END AS valid_from_dttm,
        valid_to_ts AS valid_to_dttm
    FROM snapshot_records
)
    {% if var('include_address', false) %}
    ,
    address_candidates AS (
        SELECT
            customer_versions.customer_id,
            customer_versions.snapshot_valid_from_ts,
            UPPER(TRIM(address_history.address_type)) AS address_type,
            CAST(NULLIF(CONCAT_WS(', ',
                NULLIF(TRIM(CONCAT_WS(' ',
                    NULLIF(TRIM(address_history.street), ''),
                    NULLIF(TRIM(address_history.house_number), '')
                )), ''),
                NULLIF(TRIM(address_history.city), ''),
                NULLIF(TRIM(address_history.postal_code), ''),
                NULLIF(TRIM(address_history.country), '')
            ), '') AS VARCHAR(800)) AS formatted_address,
            ROW_NUMBER() OVER (
                PARTITION BY customer_versions.customer_id,
                    customer_versions.snapshot_valid_from_ts,
                    UPPER(TRIM(address_history.address_type))
                ORDER BY address_history.address_id DESC,
                    address_history.m_valid_from_dttm DESC,
                    address_history.m_scd_id DESC
            ) AS address_rank
        FROM customer_versions
        LEFT JOIN {{ ref('b_oys_customer_address_history') }} AS address_history
            ON address_history.customer_id = customer_versions.customer_id
            AND address_history.m_valid_from_dttm <= customer_versions.snapshot_valid_from_ts
            AND address_history.m_valid_to_dttm > customer_versions.snapshot_valid_from_ts
    ),
    addresses_by_customer_version AS (
        SELECT
            customer_id,
            snapshot_valid_from_ts,
            MAX(CASE WHEN address_type = 'PERMANENT' THEN formatted_address END) AS permanent_address,
            MAX(CASE WHEN address_type = 'MAILING' THEN formatted_address END) AS mailing_address,
            MAX(CASE WHEN address_type = 'BILLING' THEN formatted_address END) AS billing_address
        FROM address_candidates
        WHERE address_rank = 1
        GROUP BY customer_id, snapshot_valid_from_ts
    )
    {% endif %}
SELECT
    CONVERT(
        VARCHAR(64),
        HASHBYTES(
            'SHA2_256',
            CONCAT(
                CAST(customer_versions.customer_id AS VARCHAR(50)),
                '|',
                CONVERT(VARCHAR(50), valid_from_dttm, 121)
            )
        ),
        2
    ) AS s_dim_customer_sk,
    customer_versions.customer_id,
    customer_versions.first_nm,
    customer_versions.last_nm,
    CONCAT(customer_versions.first_nm, ' ', customer_versions.last_nm) AS full_nm,
    {% if var('include_address', false) %}
    addresses_by_customer_version.permanent_address,
    addresses_by_customer_version.mailing_address,
    addresses_by_customer_version.billing_address,
    {% else %}
    customer_versions.snapshot_permanent_address AS permanent_address,
    customer_versions.snapshot_mailing_address AS mailing_address,
    customer_versions.snapshot_billing_address AS billing_address,
    {% endif %}
    customer_versions.valid_from_dttm,
    customer_versions.valid_to_dttm,
    CASE
        WHEN customer_versions.valid_to_dttm >= CAST('9999-12-31 00:00:00.000000' AS DATETIME2(6)) THEN 1
        ELSE 0
    END AS is_current_version_flag
FROM customer_versions
{% if var('include_address', false) %}
LEFT JOIN addresses_by_customer_version
    ON addresses_by_customer_version.customer_id = customer_versions.customer_id
    AND addresses_by_customer_version.snapshot_valid_from_ts = customer_versions.snapshot_valid_from_ts
{% endif %}