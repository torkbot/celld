# Named Cell HTTP egress

celld can give a Worker host-owned outbound HTTP capabilities while denying
ambient network access. This mode is selected by a required `celld_egress`
block in `wrangler.jsonc`:

```jsonc
{
  "name": "agent-cells",
  "main": "src/index.js",
  "durable_objects": {
    "bindings": [{ "name": "CELLS", "class_name": "Cell" }]
  },
  "celld_egress": {
    "http": [
      {
        "binding": "CONTROL_PLANE",
        "origin": "https://control.internal.example",
        "audience": "habitat-control-v1"
      }
    ]
  }
}
```

The configuration is deliberately exact:

- `http` is required and non-empty. Every entry requires `binding`, `origin`,
  and `audience`; unknown fields are rejected.
- Binding names, canonical origins, and audiences are each unique. This first
  interface has no aliases, failover origins, or shared audiences.
- An origin contains only `http` or `https`, host, and optional port. It has no
  path, query, fragment, or credentials. celld stores its canonical form.
- An audience is 1–256 visible ASCII bytes, without whitespace or commas. It
  is not trimmed or normalized.
- A named HTTP binding cannot collide with any other `env` binding. Malformed
  or duplicate deployment bindings also make a restricted deployment fail at
  deploy or startup.

The Worker receives a Fetcher-like binding. Its `fetch()` target must be a
string containing one origin-relative path and optional query:

```js
const response = await env.CONTROL_PLANE.fetch("/v1/inference?model=fast", {
  method: "POST",
  headers: { "content-type": "application/json" },
  body: JSON.stringify(input),
});
```

JavaScript chooses only that relative target, method, body, and ordinary
headers. An absolute URL, network-path reference (`//host/path`), fragment,
backslash, or line break is rejected. The configured origin never enters the
isolate.

## Host-owned request envelope

Immediately before sending a bound request, celld removes every
case-insensitive occurrence of these reserved headers and installs exactly one
of each:

| Header | Value |
| --- | --- |
| `x-celld-cell` | The exact host-retained `idFromName()` name for the active Durable Object |
| `x-celld-audience` | The binding's operator-configured audience |
| `x-celld-request-id` | A fresh 32-character lowercase hexadecimal request identity |

`Host` is also host-owned. Worker code cannot read the authoritative values
before issuance, supply them through request headers, or retain a reusable
authority object.

The capability works only during an active event for the resident Durable
Object. celld verifies that event's internal scope and residency epoch, reads
the name retained for that object, and refuses stateless Workers, unnamed
unique-ID objects, missing names, and conflicting names. The first
`idFromName(name)` route establishes the association: Rust recomputes the
namespace HMAC-derived object ID, rejects a mismatch, and persists the name.
Egress uses that retained association, never a request URL, Worker variable,
or caller header. The persisted `cell_metadata` table is host-owned: Durable
Object SQL cannot read it, mutate it, or reach it through schema objects;
direct Rust lifecycle operations bypass that Worker authorizer. If the exact
name is not an HTTP header value, issuance fails closed.

Before the network send, celld always waits for any write earlier in the same
event to pass the Cell durability/output gate, even when
`CELLD_OUTPUT_GATE=0` disables the legacy response gate. It then revalidates
the same published residency epoch immediately before handing the one-shot
request to reqwest. Losing residency later does not retroactively revoke a
request that was already issued. A decision-core stop revokes bound authority
synchronously before asynchronous isolate teardown begins.

The bound client ignores system proxy configuration and disables automatic
transport retries. All `3xx` responses are returned to Worker code without
being followed. celld never automatically resends the envelope, even to the
same origin, so a proxy, retry, or redirect cannot move or replay Cell
authority elsewhere. Transport failure details stay in host logs; Worker code
receives a generic error, so a DNS, TLS, connection, or timeout failure cannot
reveal the configured origin to the isolate.

Selecting `celld_egress` denies ambient global `fetch()` and both outbound
WebSocket forms (`new WebSocket()` and a fetch upgrade). Existing deployments
without this configuration keep their documented ambient behavior.

## Trust boundary

This envelope is host-attested against Worker code. It proves that the celld
runtime currently executing the named Cell issued the request through an
operator-selected origin capability. It is not a signature, token, shared
secret, or cryptographic proof against another trusted host process. The
single-host profile therefore places celld and the receiving services in one
trusted service boundary and protects the receiver path from untrusted Worker
JavaScript.

Origin selection and receiver authorization are conjunctive: reaching the
fixed origin is not permission to perform every operation there. A receiver
must validate the fixed `x-celld-*` envelope and authorize its audience and
Cell before any route treats Worker-supplied application responsibility
headers as evidence. celld does not authenticate application users, tenants,
agents, or service roles.
