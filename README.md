# Writing

Technical writing on backend systems, distributed messaging, and the failure modes of LLM applications.

I'm a backend engineer with seven years in Java and Python, currently working on a global telecom BSS platform — order lifecycle services across microservices, Kafka event pipelines, and Kubernetes. These pieces come out of things I've actually run in production, or built to understand a problem properly.

---

### [Idempotent Kafka Consumers: A Dedupe Cache Is Not Correctness](./idempotent-kafka-consumers.md)

*Tutorial · Kafka, Spring Boot, distributed systems*

Kafka gives you at-least-once delivery, and a surprising number of consumers are written as if it said exactly-once. This walks through what actually makes a consumer safe under redelivery: partitioning by aggregate ID, making state transitions conditional on current state, and treating deduplication as a performance optimization rather than a correctness mechanism. Includes the transaction-boundary bug that silently loses data when you write the dedupe marker inside `@Transactional`.

### [Fail-Closed PII Masking: Don't Let a Down Service Leak Your Data](./fail-closed-pii-masking.md)

*Tutorial · Java, Spring Boot, Python, application security*

A masking service that fails open sends unredacted personal data to your LLM vendor during an outage, and nothing alerts because from the application's perspective everything worked. This builds the opposite — a gateway that blocks the call when it can't do its job, audit logging that survives the gateway being down, and why length-based regex can't tell a 13-digit account number from a card without a Luhn check.

### [Your RAG Assistant Should Say "I Don't Know"](./rag-assistant-should-refuse.md)

*Opinion · RAG, LLM applications, retrieval*

Most RAG tuning effort goes into making good answers better. The behavior that decides whether a team keeps using an assistant is what happens on the queries it can't answer. On why the confidence signal lives in the retrieval layer rather than in model self-assessment, and why an evaluation set without unanswerable questions can't tell you where to set the threshold.

---

## Related work

- **[FinPilot](../)** — governance layer for AI in regulated financial settings: PII masking that fails closed, audit logging with local fallback, versioned prompts
- **[BoltAssist](../)** — RAG assistant on LangChain 1.x and ChromaDB, deployed over chat and voice via AWS Connect, Lex V2, Lambda, and Polly

*(Update these two links to point at the actual repos.)*
