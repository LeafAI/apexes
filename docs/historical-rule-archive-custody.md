# Historical Spot rule archive custody (F04.03)

The native `verify-historical-rule-source` compares the modeled Spot IOC rule
subset against exact archived exchangeInfo bytes. The optional offline custody
campaign binds those original bytes to two independently selected Ed25519
keys and independently replays the native comparison before reviewer approval.
It is a record of signed custody and modeled-rule comparison, not evidence
that Binance published the bytes at a particular time.

## Select the inputs independently

Obtain the original historical response, its declaration, and the V2 selected
rule evidence from the archive custodian. Keep these independently selected
commitments outside the candidate directory:

- Exact file SHA-256 of the serialized selection, declaration and response;
  the distinct domain-separated V2 rule commitment (RULE_PIN).
- SHA-256 of DER SubjectPublicKeyInfo for each of two distinct trusted
  Ed25519 public keys, one collector and one reviewer.
- Exact SHA-256 of a trusted locally built native verifier executable.
  Select the digest from an independent build/release record, not a binary
  delivered alongside an untrusted evidence bundle.
- A non-secret archive custody reference, such as an immutable inventory
  identifier. No credentials or private archive URLs belong in the receipt.

Use an original UTC declaration using the same canonical timestamp spelling
as the native receipt (e.g. `2026-01-01T00:00:00Z`). Input evidence files are
bounded regular files; symlinks, hardlinks, duplicate JSON keys, digest
changes and unexpected declaration schemas refuse. The native verifier
also checks the exact modeled rule values and instrument scope; Python does
not implement a second rule comparison algorithm.

## Three separate stages

Build the trusted offline verifier on a supported machine:
```sh
cargo build --locked -p apexes-backtest --bin verify-historical-rule-source
```

In Bash, populate the independently retained pins and set the common
arguments. This example uses a private directory with separate collector
and reviewer custody. Actual private signing keys should remain with their
respective operators, outside the evidence directory.

```sh
common=(
  --selection selection.json --selection-sha256 "$SELECTION_FILE_PIN"
  --declaration declaration.json --declaration-sha256 "$DECLARATION_PIN"
  --response exchange-info.json --response-sha256 "$RESPONSE_PIN"
  --rule-sha256 "$RULE_PIN"
  --collector-key-sha256 "$COLLECTOR_KEY_PIN"
  --reviewer-key-sha256 "$REVIEWER_KEY_PIN"
  --custody-reference "$CUSTODY_REFERENCE"
)
python3 scripts/attest_historical_rule_source.py prepare-capture \
  "${common[@]}" --output collector.msg
# On the collector's trusted machine:
openssl pkeyutl -sign -rawin -inkey collector-private.pem \
  -in collector.msg -out collector.sig
```

The collector statement signs the source and declared timestamps, the exact
three file digests, the V2 rule commitment and both role pins. It explicitly
does not claim the native comparison has yet run.

```sh
review=(
  --verifier /trusted/build/verify-historical-rule-source
  --verifier-sha256 "$VERIFIER_PIN"
  --collector-public-key collector-public.pem --collector-signature collector.sig
)
python3 scripts/attest_historical_rule_source.py prepare-review \
  "${common[@]}" "${review[@]}" --output reviewer.msg
# On the independent reviewer's trusted machine:
openssl pkeyutl -sign -rawin -inkey reviewer-private.pem \
  -in reviewer.msg -out reviewer.sig
```

The reviewer verifies the collector signature and re-runs the exact pinned
native verifier against private copies of the independently selected inputs.
The executable itself is copied and hashed before execution; a changed path
cannot substitute a different binary after selection. The reviewer signs
the canonical native receipt digest, the exact collector signature digest
and collector statement digest, the binary digest, scope and role pins.

```sh
python3 scripts/attest_historical_rule_source.py verify \
  "${common[@]}" "${review[@]}" \
  --reviewer-public-key reviewer-public.pem --reviewer-signature reviewer.sig \
  --output verified-custody.json
```

Verification reconstructs both messages and repeats the native comparison;
it never trusts a supplied receipt in place of original inputs. Output is
exclusive, private, and only published after input identity checks and both
signatures pass. A candidate with recomputed outer pins still cannot reuse
signatures from different bytes, source reference, role keys or verifier.

## Scope and qualification limits

Distinct pinned signing keys do not prove distinct people, trustworthy
custody, exchange origin, contemporaneous publication, clock accuracy,
complete effective-interval continuity, coverage, or all venue filters.
The trusted executable, Python/OpenSSL runtime and OS are part of the
operator's trust boundary. The receipt explicitly leaves independent
operator identity, verifier build provenance and source/time authenticity
unverified. It does not authorize trading, modify replay matching, or
automatically upgrade any native context/report qualification flag.

CI exercises tamper/refusal paths using synthetic archives and real Ed25519
keys, and a separate test runs the actual Rust verifier against a generated
native V2 rule fixture. These are reproducible implementation checks, not
production evidence. F04.03 still requires independently authenticated
historical-source evidence and actual authorized service qualification.
