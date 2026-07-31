# Fail-Closed PII Masking: Don't Let a Down Service Leak Your Data

Here's a bug I've seen shipped more than once.

A team puts a masking service in front of their LLM calls. Customer support text goes in, personal data gets redacted, the sanitized version goes to OpenAI. Reviewed, approved, deployed.

Then the masking service goes down at 3am. And the code looks like this:

```python
try:
    text = mask_pii(user_input)
except Exception:
    logger.warning("masking unavailable, continuing")
    text = user_input          # <-- raw customer data, now going to a third party
```

Every request during that outage sends unredacted personal data to an external API. Nothing alerts. Nothing fails. The dashboards are green because from the application's perspective, everything worked.

That's a **fail-open** control, and for anything touching personal data it's the wrong default. This tutorial builds the opposite: a masking gateway that blocks the LLM call when it can't do its job, plus audit logging that survives the gateway being down. Spring Boot for the gateway, Python for the AI core.

## Fail-open vs. fail-closed, concretely

A security control has to decide what happens when it breaks.

**Fail-open** keeps the system available and drops the protection. Right for a recommendation widget. Wrong for anything where the protection is the point.

**Fail-closed** keeps the protection and drops availability. The request errors. A user sees a failure. That's the correct outcome when the alternative is silently exfiltrating personal data to a vendor.

The uncomfortable part is that fail-closed means deliberately building something that breaks more often. That's not a bug. An outage you can see costs you an incident channel and an apology. A leak you can't see costs you a regulatory finding eighteen months later, discovered by someone else.

Two other properties matter as much as the direction:

- **The control lives in one place.** If both the Python service and the Java gateway can mask, they will drift, and you'll be unable to answer "was this request masked?" for any given day.
- **Audit logging fails the other way.** Masking should fail closed. Logging should fail *safe* — never block a legitimate request, but never lose a record either. Different requirement, different design. We'll do both.

## Step 1: The gateway endpoint

The gateway owns masking. Nothing else is allowed to.

```java
@RestController
@RequestMapping("/api")
public class SanitizeController {

    private final Sanitizer sanitizer;

    public SanitizeController(Sanitizer sanitizer) {
        this.sanitizer = sanitizer;
    }

    @PostMapping("/sanitize")
    public ResponseEntity<SanitizeResponse> sanitize(@RequestBody SanitizeRequest req) {
        if (req.text() == null) {
            return ResponseEntity.badRequest().build();
        }
        SanitizeResult result = sanitizer.mask(req.text(), req.maskNames());
        return ResponseEntity.ok(new SanitizeResponse(
            result.text(),
            result.found(),      // {"EMAIL": 2, "PHONE": 1}
            !result.found().isEmpty()
        ));
    }
}
```

Returning `found` — a count per PII type — rather than just the masked text matters. That count becomes an audit field, and it's how you later answer "how much personal data was actually flowing through this endpoint in March?"

The `Sanitizer` itself is ordered passes. Order matters: emails go first, because an email like `user1234567890@bank.com` contains a digit run that a numeric pattern would otherwise eat and mislabel.

But ordering alone isn't enough, and this is worth dwelling on because I got it wrong the first time.

### Ordering doesn't disambiguate overlapping numeric formats

My first version was four regexes applied in sequence, with the card pattern before the account pattern:

```java
new Rule("CARD",    Pattern.compile("\\b(?:\\d[ -]*?){13,16}\\b")),
new Rule("ACCOUNT", Pattern.compile("\\b\\d{10,14}\\b"))
```

Card numbers are 13–19 digits. Bank account numbers, in many countries, are 10–14. **They overlap.** A 13-digit account number hits the card pattern first and gets masked as `[CARD]`.

The data is still protected — that part's fine. But your audit counts now say you processed a card when you didn't. And since the whole argument for logging `found` counts is that you can later answer "how much personal data flowed through here," a control that mislabels its own output has quietly undermined its own reason to exist.

Length can't separate these. You need to actually validate. Card numbers carry a Luhn checksum; account numbers don't:

```java
@Component
public class Sanitizer {

    private static final Pattern EMAIL   = Pattern.compile("[\\w.+-]+@[\\w-]+\\.[\\w.]+");
    private static final Pattern CARDISH = Pattern.compile("\\b(?:\\d[ -]?){12,18}\\d\\b");
    private static final Pattern PHONE   = Pattern.compile("\\b0\\d{1,2}[- ]?\\d{3,4}[- ]?\\d{4}\\b");
    private static final Pattern ACCOUNT = Pattern.compile("\\b\\d{10,14}\\b");

    public SanitizeResult mask(String input, boolean maskNames) {
        Map<String, Integer> found = new LinkedHashMap<>();

        String out = replaceAll(input, EMAIL, "[EMAIL]", found, "EMAIL");
        out = maskCards(out, found);                       // Luhn-validated
        out = replaceAll(out, PHONE,   "[PHONE]",   found, "PHONE");
        out = replaceAll(out, ACCOUNT, "[ACCOUNT]", found, "ACCOUNT");

        if (maskNames) { /* locale-specific name handling */ }
        return new SanitizeResult(out, found);
    }

    /** Replaces only digit runs that pass Luhn; leaves the rest for later rules. */
    private String maskCards(String in, Map<String, Integer> found) {
        Matcher m = CARDISH.matcher(in);
        StringBuilder sb = new StringBuilder();
        int count = 0;
        while (m.find()) {
            String digits = m.group().replaceAll("\\D", "");
            if (digits.length() >= 13 && digits.length() <= 19 && luhnValid(digits)) {
                m.appendReplacement(sb, "[CARD]");
                count++;
            } else {
                m.appendReplacement(sb, Matcher.quoteReplacement(m.group()));
            }
        }
        m.appendTail(sb);
        if (count > 0) found.put("CARD", count);
        return sb.toString();
    }

    static boolean luhnValid(String digits) {
        int sum = 0;
        boolean alternate = false;
        for (int i = digits.length() - 1; i >= 0; i--) {
            int d = digits.charAt(i) - '0';
            if (alternate) {
                d *= 2;
                if (d > 9) d -= 9;
            }
            sum += d;
            alternate = !alternate;
        }
        return sum % 10 == 0;
    }

    private String replaceAll(String in, Pattern p, String tag,
                              Map<String, Integer> found, String label) {
        Matcher m = p.matcher(in);
        StringBuilder sb = new StringBuilder();
        int count = 0;
        while (m.find()) { m.appendReplacement(sb, tag); count++; }
        m.appendTail(sb);
        if (count > 0) found.put(label, count);
        return sb.toString();
    }
}
```

The key line is the `else` branch in `maskCards`: a digit run that fails Luhn is **put back unchanged**, so the account rule can claim it on the next pass. Sequential passes with a validation gate, rather than sequential passes alone.

Verify with cases that straddle the boundary:

| Input | Expected |
|---|---|
| `4111-1111-1111-1111` | `[CARD]` (Luhn-valid, 16) |
| `378282246310005` | `[CARD]` (Amex, 15) |
| `1234567890123` | `[ACCOUNT]` (13 digits, fails Luhn) |
| `010-1234-5678` | `[PHONE]` |
| `user1234567890@bank.com` | `[EMAIL]` — not partially eaten |

That third row is the one that fails without Luhn validation. Put it in your test suite.

Two more practical notes. Regex catches structured PII (emails, cards, phones, IDs) reliably and unstructured PII (names, addresses) unreliably — for names you'll want NER or a locale-specific approach, and you should expect false positives. And keep the `maskNames` flag, because over-masking names destroys the context the model needs to be useful. Make that a caller decision, not a hardcoded one.

## Step 2: The client that refuses to degrade

This is where fail-closed actually lives.

```python
import os
import requests

GATEWAY = os.environ.get("GATEWAY_URL")
TIMEOUT = 3.0


class MaskingUnavailable(RuntimeError):
    """Raised when masking cannot be verified. Callers must not proceed."""


def mask(text: str, mask_names: bool = True) -> tuple[str, dict]:
    if not GATEWAY:
        raise MaskingUnavailable("GATEWAY_URL is not configured")

    try:
        resp = requests.post(
            f"{GATEWAY}/api/sanitize",
            json={"text": text, "maskNames": mask_names},
            timeout=TIMEOUT,
        )
        resp.raise_for_status()
    except requests.RequestException as e:
        raise MaskingUnavailable(f"masking gateway unreachable: {e}") from e

    body = resp.json()
    if "text" not in body:
        raise MaskingUnavailable("malformed gateway response")

    return body["text"], body.get("found", {})
```

There is no `except: return text` branch. There is no local fallback masker. The three ways this function can fail — unconfigured, unreachable, malformed — all raise, and `MaskingUnavailable` is never caught anywhere upstream of the LLM call.

That last part is the discipline. It is very tempting, six months later, for someone to wrap this in a try/except to fix a flaky test or a noisy alert. Leave a comment saying why not, and write a test that fails if the fallback reappears (Step 4).

## Step 3: Audit logging that fails safe

Masking blocks on failure. Logging must not — but it also must not lose records. So: try the gateway, fall back to local durable storage.

```python
import json, sqlite3, hashlib
from datetime import datetime, timezone

LOCAL_DB = "audit_fallback.db"


def _local_write(record: dict) -> None:
    con = sqlite3.connect(LOCAL_DB)
    con.execute("""CREATE TABLE IF NOT EXISTS audit
                   (ts TEXT, prompt_version TEXT, pii_found TEXT,
                    input_hash TEXT, output_hash TEXT, synced INTEGER DEFAULT 0)""")
    con.execute("INSERT INTO audit VALUES (?,?,?,?,?,0)", (
        record["ts"], record["prompt_version"],
        json.dumps(record["pii_found"]),
        record["input_hash"], record["output_hash"],
    ))
    con.commit()
    con.close()


def audit(prompt_version: str, pii_found: dict, raw_in: str, raw_out: str) -> None:
    record = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "prompt_version": prompt_version,
        "pii_found": pii_found,
        "input_hash": hashlib.sha256(raw_in.encode()).hexdigest(),
        "output_hash": hashlib.sha256(raw_out.encode()).hexdigest(),
    }
    try:
        requests.post(f"{GATEWAY}/api/audit", json=record, timeout=TIMEOUT).raise_for_status()
    except requests.RequestException:
        _local_write(record)          # never lose the record, never block the caller
```

Note what's stored: **hashes, not content.** You can prove a given input produced a given output without the audit log itself becoming a second copy of the personal data you just went to the trouble of masking. An audit log full of raw prompts is a liability, not a control.

The `synced` column exists so a background job can drain local records to the gateway once it recovers.

## Step 4: Test the failure path, not the happy path

The happy path will get tested by everyone. The failure path is the one that regresses silently.

```python
import pytest

def test_blocks_when_gateway_unset(monkeypatch):
    monkeypatch.setattr("masking.GATEWAY", None)
    with pytest.raises(MaskingUnavailable):
        mask("card 4111-1111-1111-1111")


def test_blocks_when_gateway_down(monkeypatch):
    def boom(*a, **k):
        raise requests.ConnectionError("refused")
    monkeypatch.setattr(requests, "post", boom)
    with pytest.raises(MaskingUnavailable):
        mask("email a@b.com")


def test_audit_falls_back_locally(monkeypatch, tmp_path):
    monkeypatch.setattr("masking.LOCAL_DB", str(tmp_path / "a.db"))
    monkeypatch.setattr(requests, "post",
                        lambda *a, **k: (_ for _ in ()).throw(requests.Timeout()))
    audit("v2", {"EMAIL": 1}, "in", "out")
    con = sqlite3.connect(str(tmp_path / "a.db"))
    assert con.execute("SELECT COUNT(*) FROM audit").fetchone()[0] == 1
```

Three tests, and together they encode the whole design decision: masking raises, audit doesn't, records survive. If someone adds a fallback masker, the first two fail. That's the point.

## What this buys you

When someone asks whether personal data ever reached your LLM vendor unmasked, you can answer from evidence rather than from memory. The masking path has exactly one implementation, it has no degraded mode, and the audit trail is durable through the outage that would have caused the leak.

The tradeoff is real: requests fail when the gateway is down, and you need to run and monitor one more service. Make it boring — health checks, alerting, a replica. A masking gateway that's down often enough to be annoying will eventually get a fallback added by someone under deadline pressure, and then you have a fail-open control with fail-closed documentation, which is worse than either.

---

**About the author** — SungSim Yang is a backend engineer with seven years in Java and Python. He currently works on a global telecom BSS platform, building order lifecycle services across microservices, Kafka event pipelines, and Kubernetes. Before that he built corporate valuation systems at a securities pricing firm and the Korea Exchange index platform. CKA and AWS Certified Developer — Associate. Based in Seoul.
