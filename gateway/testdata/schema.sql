-- Schema for gateway DB tests. The controller application owns the real
-- migrations. Below the nodes/users stubs is a schema-only dump of the fleet
-- tables as the controller creates them; regenerate it with pg_dump when they change.

CREATE TABLE public.users (id bigserial PRIMARY KEY);

CREATE TABLE public.nodes (
  id                    bigserial PRIMARY KEY,
  hostname              character varying,
  primary_ip            character varying,
  public_ip             character varying,
  active                boolean NOT NULL DEFAULT true,
  control_transport     character varying NOT NULL DEFAULT 'http_admin',
  docker_certs_by_agent boolean NOT NULL DEFAULT false,
  changelog_cursor      bigint NOT NULL DEFAULT 0,
  agent_instance_id     character varying
);

--
-- PostgreSQL database dump
--



SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: agent_changelog_inbox; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.agent_changelog_inbox (
    id bigint NOT NULL,
    node_id bigint NOT NULL,
    instance_id character varying NOT NULL,
    seq bigint NOT NULL,
    entity_type character varying NOT NULL,
    entry jsonb NOT NULL,
    received_at timestamp(6) without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    projected_at timestamp(6) without time zone
);


--
-- Name: agent_changelog_inbox_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.agent_changelog_inbox_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: agent_changelog_inbox_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.agent_changelog_inbox_id_seq OWNED BY public.agent_changelog_inbox.id;


--
-- Name: fleet_certificates; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.fleet_certificates (
    id bigint NOT NULL,
    node_id bigint,
    kind character varying NOT NULL,
    serial character varying NOT NULL,
    not_before timestamp(6) without time zone,
    not_after timestamp(6) without time zone NOT NULL,
    fingerprint_sha256 character varying NOT NULL,
    revoked_at timestamp(6) without time zone,
    revoked_reason character varying,
    created_at timestamp(6) without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    CONSTRAINT fleet_certificates_kind CHECK (((kind)::text = ANY (ARRAY['node_identity'::text, 'docker_server'::text, 'gateway_server'::text, 'docker_client'::text]))),
    CONSTRAINT fleet_certificates_serial_lower_hex CHECK (((serial)::text ~ '^[0-9a-f]+$'::text))
);


--
-- Name: fleet_certificates_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.fleet_certificates_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: fleet_certificates_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.fleet_certificates_id_seq OWNED BY public.fleet_certificates.id;


--
-- Name: fleet_enrollment_tokens; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.fleet_enrollment_tokens (
    id bigint NOT NULL,
    node_id bigint NOT NULL,
    token_digest character varying(64) NOT NULL,
    expires_at timestamp(6) without time zone NOT NULL,
    used_at timestamp(6) without time zone,
    created_by_id bigint,
    created_at timestamp(6) without time zone NOT NULL,
    updated_at timestamp(6) without time zone NOT NULL
);


--
-- Name: fleet_enrollment_tokens_id_seq; Type: SEQUENCE; Schema: public; Owner: -
--

CREATE SEQUENCE public.fleet_enrollment_tokens_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: fleet_enrollment_tokens_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: -
--

ALTER SEQUENCE public.fleet_enrollment_tokens_id_seq OWNED BY public.fleet_enrollment_tokens.id;


--
-- Name: fleet_gateway_status; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.fleet_gateway_status (
    id integer NOT NULL,
    heartbeat_at timestamp(6) without time zone NOT NULL,
    started_at timestamp(6) without time zone NOT NULL,
    version character varying,
    CONSTRAINT fleet_gateway_status_singleton CHECK ((id = 1))
);


--
-- Name: fleet_node_streams; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.fleet_node_streams (
    node_id bigint NOT NULL,
    connected boolean DEFAULT false NOT NULL,
    session_id uuid,
    instance_id character varying,
    agent_version character varying,
    connected_at timestamp(6) without time zone,
    disconnected_at timestamp(6) without time zone,
    last_seen_at timestamp(6) without time zone,
    ingested_seq bigint DEFAULT 0 NOT NULL,
    high_water bigint DEFAULT 0 NOT NULL,
    docker_ok boolean,
    docker_error text,
    docker_checked_at timestamp(6) without time zone,
    docker_cert_issuer character varying,
    docker_cert_not_after timestamp(6) without time zone,
    docker_restarted_at timestamp(6) without time zone,
    docker_verified_at timestamp(6) without time zone,
    docker_verified boolean,
    updated_at timestamp(6) without time zone DEFAULT CURRENT_TIMESTAMP NOT NULL,
    CONSTRAINT fleet_node_streams_docker_cert_issuer CHECK (((docker_cert_issuer IS NULL) OR ((docker_cert_issuer)::text = ANY (ARRAY['vault'::text, 'fleet'::text]))))
);


--
-- Name: agent_changelog_inbox id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.agent_changelog_inbox ALTER COLUMN id SET DEFAULT nextval('public.agent_changelog_inbox_id_seq'::regclass);


--
-- Name: fleet_certificates id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.fleet_certificates ALTER COLUMN id SET DEFAULT nextval('public.fleet_certificates_id_seq'::regclass);


--
-- Name: fleet_enrollment_tokens id; Type: DEFAULT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.fleet_enrollment_tokens ALTER COLUMN id SET DEFAULT nextval('public.fleet_enrollment_tokens_id_seq'::regclass);


--
-- Name: agent_changelog_inbox agent_changelog_inbox_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.agent_changelog_inbox
    ADD CONSTRAINT agent_changelog_inbox_pkey PRIMARY KEY (id);


--
-- Name: fleet_certificates fleet_certificates_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.fleet_certificates
    ADD CONSTRAINT fleet_certificates_pkey PRIMARY KEY (id);


--
-- Name: fleet_enrollment_tokens fleet_enrollment_tokens_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.fleet_enrollment_tokens
    ADD CONSTRAINT fleet_enrollment_tokens_pkey PRIMARY KEY (id);


--
-- Name: fleet_gateway_status fleet_gateway_status_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.fleet_gateway_status
    ADD CONSTRAINT fleet_gateway_status_pkey PRIMARY KEY (id);


--
-- Name: fleet_node_streams fleet_node_streams_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.fleet_node_streams
    ADD CONSTRAINT fleet_node_streams_pkey PRIMARY KEY (node_id);


--
-- Name: index_agent_changelog_inbox_on_node_instance_seq; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX index_agent_changelog_inbox_on_node_instance_seq ON public.agent_changelog_inbox USING btree (node_id, instance_id, seq);


--
-- Name: index_agent_changelog_inbox_on_received_at; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX index_agent_changelog_inbox_on_received_at ON public.agent_changelog_inbox USING btree (received_at);


--
-- Name: index_agent_changelog_inbox_unprojected; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX index_agent_changelog_inbox_unprojected ON public.agent_changelog_inbox USING btree (node_id, instance_id, seq) WHERE (projected_at IS NULL);


--
-- Name: index_fleet_certificates_on_node_id_and_kind_and_not_after; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX index_fleet_certificates_on_node_id_and_kind_and_not_after ON public.fleet_certificates USING btree (node_id, kind, not_after);


--
-- Name: index_fleet_certificates_on_serial; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX index_fleet_certificates_on_serial ON public.fleet_certificates USING btree (serial);


--
-- Name: index_fleet_enrollment_tokens_on_created_by_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX index_fleet_enrollment_tokens_on_created_by_id ON public.fleet_enrollment_tokens USING btree (created_by_id);


--
-- Name: index_fleet_enrollment_tokens_on_node_id; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX index_fleet_enrollment_tokens_on_node_id ON public.fleet_enrollment_tokens USING btree (node_id);


--
-- Name: index_fleet_enrollment_tokens_on_token_digest; Type: INDEX; Schema: public; Owner: -
--

CREATE UNIQUE INDEX index_fleet_enrollment_tokens_on_token_digest ON public.fleet_enrollment_tokens USING btree (token_digest);


--
-- Name: fleet_enrollment_tokens fk_rails_016429b12e; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.fleet_enrollment_tokens
    ADD CONSTRAINT fk_rails_016429b12e FOREIGN KEY (created_by_id) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: agent_changelog_inbox fk_rails_1511d289a2; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.agent_changelog_inbox
    ADD CONSTRAINT fk_rails_1511d289a2 FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;


--
-- Name: fleet_enrollment_tokens fk_rails_3ea55068c0; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.fleet_enrollment_tokens
    ADD CONSTRAINT fk_rails_3ea55068c0 FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;


--
-- Name: fleet_node_streams fk_rails_aed0b6a6f6; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.fleet_node_streams
    ADD CONSTRAINT fk_rails_aed0b6a6f6 FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE CASCADE;


--
-- Name: fleet_certificates fk_rails_b4e21fede6; Type: FK CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.fleet_certificates
    ADD CONSTRAINT fk_rails_b4e21fede6 FOREIGN KEY (node_id) REFERENCES public.nodes(id) ON DELETE SET NULL;


--
-- PostgreSQL database dump complete
--


