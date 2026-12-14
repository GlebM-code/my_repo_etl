CREATE SCHEMA IF NOT EXISTS raw;

CREATE SCHEMA IF NOT EXISTS stg;

CREATE SCHEMA IF NOT EXISTS ods;

CREATE SCHEMA IF NOT EXISTS cdm;

CREATE SCHEMA IF NOT EXISTS rep;

CREATE TABLE IF NOT EXISTS raw.user_order_log (
    id bigint,
    uniq_id varchar,
    date_time timestamp,
    city_id bigint,
    city_name varchar,
    customer_id bigint,
    first_name varchar,
    last_name varchar,
    item_id bigint,
    item_name varchar,
    quantity bigint,
    payment_amount numeric(14, 2),
    CONSTRAINT user_order_log_pkey PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS raw.user_activity_log (
    id bigint,
    uniq_id varchar,
    date_time timestamp,
    action_id bigint,
    customer_id bigint,
    quantity bigint,
    CONSTRAINT user_activity_log_pkey PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS ods.user_order_log (
    id bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
    uniq_id varchar,
    date_time timestamp,
    city_id bigint,
    city_name varchar,
    customer_id bigint,
    first_name varchar,
    last_name varchar,
    item_id bigint,
    item_name varchar,
    quantity bigint,
    payment_amount numeric(14, 2),
    CONSTRAINT user_order_log_pkey PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS ods.user_activity_log (
    id bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
    uniq_id varchar,
    date_time timestamp,
    action_id bigint,
    customer_id bigint,
    quantity bigint,
    CONSTRAINT user_activity_log_pkey PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS stg.d_city (
    id bigint,
    city_id bigint NOT NULL,
    city_name varchar
);

CREATE TABLE IF NOT EXISTS stg.d_customer (
    id bigint,
    customer_id bigint NOT NULL,
    first_name varchar,
    last_name varchar
);

CREATE TABLE IF NOT EXISTS stg.d_item (
    id bigint,
    item_id bigint NOT NULL,
    item_name varchar
);

CREATE TABLE IF NOT EXISTS cdm.d_city (
    id bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
    city_id bigint NOT NULL,
    city_name varchar,
    start_date date NOT NULL,
    end_date date NOT NULL,
    CONSTRAINT d_city_pkey PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS cdm.d_customer (
    id bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
    customer_id bigint NOT NULL,
    first_name varchar,
    last_name varchar,
    start_date date NOT NULL,
    end_date date NOT NULL,
    CONSTRAINT d_customer_pkey PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS cdm.d_item (
    id bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
    item_id bigint NOT NULL,
    item_name varchar,
    start_date date NOT NULL,
    end_date date NOT NULL,
    CONSTRAINT d_item_pkey PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS cdm.f_activity (
    id bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
    activity_id varchar NOT NULL UNIQUE,
    create_date date,
    customer_id bigint,
    action_id bigint,
    quantity bigint,
    CONSTRAINT f_activity_pkey PRIMARY KEY (id),
    CONSTRAINT fk_customer FOREIGN KEY (customer_id) REFERENCES cdm.d_customer (id)
);

CREATE TABLE IF NOT EXISTS cdm.f_order (
    id bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
    order_id varchar NOT NULL UNIQUE,
    create_date date,
    customer_id bigint,
    city_id bigint,
    item_id bigint,
    quantity bigint,
    payment_amount numeric(14, 2),
    CONSTRAINT f_order_pkey PRIMARY KEY (id),
    CONSTRAINT fk_city FOREIGN KEY (city_id) REFERENCES cdm.d_city (id),
    CONSTRAINT fk_customer FOREIGN KEY (customer_id) REFERENCES cdm.d_customer (id),
    CONSTRAINT fk_item FOREIGN KEY (item_id) REFERENCES cdm.d_item (id)
);

