# Live parity preparation (read-only)

Source is the tested current demo snapshot. The shared implementation preserves
the 1% fee reserve and remaining shared collateral sizing, strict proportional
size, 0.2% FOK entry cap, confirmed-source-fill behavior, native whole-position
limit TP planning and verified isolated-margin accounting. The same planning
methods are exercised by both adapters in offline tests.

The live preflight command reads signed USDT balance, account identity, position
mode, positions and open orders, and fresh public snapshots from each configured
source. It does NOT seed historical positions, send orders, modify leverage,
margin, or protection, or use old live journals. All non-GET requests and the
order-enable flag are rejected. The prior live executable is not a recovery
reference.

The exchange's documented live margin-history `list` container is normalized;
only identical and unambiguous records satisfy the existing verifier. Live
response precision, actual margin transfer acceptance, order/TP placement,
replacement and close reconciliation remain unverified against a funded live
account. Unit tests are not evidence of live execution or guaranteed returns.
