CREATE TABLE cdm.f_customer_research(
        id           BIGINT GENERATED ALWAYS AS IDENTITY NOT NULL,
        date_id      TIMESTAMP NOT NULL,
        category_id  BIGINT,
        city_id      BIGINT,
        sales_qty    BIGINT,
        sales_amt    BIGINT,
        CONSTRAINT f_research_pkey PRIMARY KEY (id),
        CONSTRAINT fk_city FOREIGN KEY (city_id) REFERENCES cdm.d_city (id)
);
