CREATE TABLE public.accounts (
    id integer PRIMARY KEY,
    owner_name text NOT NULL,
    status text NOT NULL
);

INSERT INTO public.accounts VALUES
    (101, 'Anna', 'ACTIVE'),
    (102, 'Ivan', 'ACTIVE');

CREATE PUBLICATION lab_accounts FOR TABLE public.accounts;
