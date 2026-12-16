--
-- PostgreSQL database dump
--


-- Dumped from database version 15.20 (Debian 15.20-1.pgdg13+1)
-- Dumped by pg_dump version 15.20 (Debian 15.20-1.pgdg13+1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: protein_history; Type: TABLE; Schema: dds; Owner: de_user
--

CREATE TABLE dds.protein_history (
    accession character varying(20),
    entry_name character varying(20),
    protein_name text,
    gene_names text,
    organism text,
    taxon_id integer,
    sequence_length integer,
    mass integer,
    sequence text,
    reviewed boolean,
    is_isoform boolean,
    ec_numbers text,
    keywords text,
    row_hash character(64),
    source_batch_id text,
    source_updated_at timestamp with time zone,
    dbt_scd_id text,
    dbt_updated_at timestamp without time zone,
    dbt_valid_from timestamp without time zone,
    dbt_valid_to timestamp without time zone
);


ALTER TABLE dds.protein_history OWNER TO de_user;

--
-- Name: proteins; Type: TABLE; Schema: ods; Owner: de_user
--

CREATE TABLE ods.proteins (
    accession character varying(20) NOT NULL,
    entry_name character varying(20) NOT NULL,
    protein_name text NOT NULL,
    gene_names text,
    organism text NOT NULL,
    taxon_id integer NOT NULL,
    sequence_length integer NOT NULL,
    mass integer,
    sequence text NOT NULL,
    reviewed boolean NOT NULL,
    is_isoform boolean NOT NULL,
    ec_numbers text,
    keywords text,
    source_updated_at timestamp with time zone,
    row_hash character(64) NOT NULL,
    source_batch_id text NOT NULL,
    first_seen_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    updated_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT proteins_mass_check CHECK ((mass > 0)),
    CONSTRAINT proteins_sequence_length_check CHECK ((sequence_length > 0))
);


ALTER TABLE ods.proteins OWNER TO de_user;

--
-- Name: change_log; Type: TABLE; Schema: ods; Owner: de_user
--

CREATE TABLE ods.change_log (
    change_id bigint NOT NULL,
    batch_id text NOT NULL,
    accession character varying(20) NOT NULL,
    operation character varying(10) NOT NULL,
    old_row_hash character(64),
    new_row_hash character(64),
    changed_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT change_log_operation_check CHECK (((operation)::text = ANY ((ARRAY['INSERT'::character varying, 'UPDATE'::character varying, 'DELETE'::character varying])::text[])))
);


ALTER TABLE ods.change_log OWNER TO de_user;

--
-- Name: change_log_change_id_seq; Type: SEQUENCE; Schema: ods; Owner: de_user
--

CREATE SEQUENCE ods.change_log_change_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER TABLE ods.change_log_change_id_seq OWNER TO de_user;

--
-- Name: change_log_change_id_seq; Type: SEQUENCE OWNED BY; Schema: ods; Owner: de_user
--

ALTER SEQUENCE ods.change_log_change_id_seq OWNED BY ods.change_log.change_id;


--
-- Name: snapshots; Type: TABLE; Schema: stg; Owner: de_user
--

CREATE TABLE stg.snapshots (
    batch_id text NOT NULL,
    as_of timestamp with time zone NOT NULL,
    mode text NOT NULL,
    complete boolean NOT NULL,
    records_count integer NOT NULL,
    sha256 character(64) NOT NULL,
    loaded_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT snapshots_complete_check CHECK (complete),
    CONSTRAINT snapshots_mode_check CHECK ((mode = 'full'::text)),
    CONSTRAINT snapshots_records_count_check CHECK ((records_count > 0))
);


ALTER TABLE stg.snapshots OWNER TO de_user;

--
-- Name: change_log change_id; Type: DEFAULT; Schema: ods; Owner: de_user
--

ALTER TABLE ONLY ods.change_log ALTER COLUMN change_id SET DEFAULT nextval('ods.change_log_change_id_seq'::regclass);


--
-- Name: change_log change_log_batch_id_accession_key; Type: CONSTRAINT; Schema: ods; Owner: de_user
--

ALTER TABLE ONLY ods.change_log
    ADD CONSTRAINT change_log_batch_id_accession_key UNIQUE (batch_id, accession);


--
-- Name: change_log change_log_pkey; Type: CONSTRAINT; Schema: ods; Owner: de_user
--

ALTER TABLE ONLY ods.change_log
    ADD CONSTRAINT change_log_pkey PRIMARY KEY (change_id);


--
-- Name: proteins proteins_pkey; Type: CONSTRAINT; Schema: ods; Owner: de_user
--

ALTER TABLE ONLY ods.proteins
    ADD CONSTRAINT proteins_pkey PRIMARY KEY (accession);


--
-- Name: snapshots snapshots_as_of_key; Type: CONSTRAINT; Schema: stg; Owner: de_user
--

ALTER TABLE ONLY stg.snapshots
    ADD CONSTRAINT snapshots_as_of_key UNIQUE (as_of);


--
-- Name: snapshots snapshots_pkey; Type: CONSTRAINT; Schema: stg; Owner: de_user
--

ALTER TABLE ONLY stg.snapshots
    ADD CONSTRAINT snapshots_pkey PRIMARY KEY (batch_id);


--
-- Name: ix_ods_change_log_batch; Type: INDEX; Schema: ods; Owner: de_user
--

CREATE INDEX ix_ods_change_log_batch ON ods.change_log USING btree (batch_id);


--
-- Name: ix_ods_proteins_batch; Type: INDEX; Schema: ods; Owner: de_user
--

CREATE INDEX ix_ods_proteins_batch ON ods.proteins USING btree (source_batch_id);


--
-- Name: ix_ods_proteins_hash; Type: INDEX; Schema: ods; Owner: de_user
--

CREATE INDEX ix_ods_proteins_hash ON ods.proteins USING btree (row_hash);


--
-- Name: change_log change_log_batch_id_fkey; Type: FK CONSTRAINT; Schema: ods; Owner: de_user
--

ALTER TABLE ONLY ods.change_log
    ADD CONSTRAINT change_log_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES stg.snapshots(batch_id);


--
-- Name: proteins proteins_source_batch_id_fkey; Type: FK CONSTRAINT; Schema: ods; Owner: de_user
--

ALTER TABLE ONLY ods.proteins
    ADD CONSTRAINT proteins_source_batch_id_fkey FOREIGN KEY (source_batch_id) REFERENCES stg.snapshots(batch_id);


--
-- PostgreSQL database dump complete
--


