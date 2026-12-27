# Security

## Reporting a vulnerability

Report it privately: **Security → Report a vulnerability** on the [GitHub repository](https://github.com/Bayramooov/pg-throttle/security/advisories/new). Please don't open a public issue. You will get an answer within a week.

Only the latest release gets fixes.

## What pg-throttle trusts

- **Whoever can add jobs.** Job `data` goes to your handler as it is. Validate it there if it comes from users.
- **Whoever can write to the table.** They decide what your handlers run. Give the table to the worker's role only, and set `schema` if other roles can create tables on its `search_path`.
- **Your handler.** Its results and error messages are stored in the table as plain text. Don't return or throw secrets.
