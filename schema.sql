create extension if not exists vector;
create table if not exists kb_chunks(
 idx text, doc text, ver int, part int, scope text, tenant text, kind text,
 title text, body text, vec vector(384), primary key(idx,doc,part));
create table if not exists facts(
 ns text, owner text, k text, val text, rev int, deleted boolean, primary key(ns,owner,k));
create table if not exists memory_vectors(
 ns text, owner text, k text, rev int, vec vector(384),primary key(ns,owner,k));
create table if not exists dialogs(ns text, owner text, sid text, primary key(ns,owner,sid));
create table if not exists requests(
 id text primary key, ns text, owner text, sid text, ik text, fingerprint text,
 created timestamptz default now(), status text, config text, answer text, trace jsonb,
 unique(ns,owner,ik));
create unique index if not exists busy on requests(ns,owner,sid) where status='running';
create table if not exists messages(
 seq bigserial primary key,id text references requests(id), ns text, owner text, sid text,
 question text, answer text, active boolean default true);
create table if not exists proposals(
 id text primary key, ns text, owner text, sid text, body jsonb, status text, ticket text);
