# Your RAG Assistant Should Say "I Don't Know"

Most teams building a RAG assistant spend their tuning budget on one question: how do we make the answers better? Better chunking, better embeddings, a reranker, maybe a bigger model.

That's the wrong first question. The behavior that determines whether your assistant survives contact with real users isn't how good the good answers are. It's what happens on the queries where retrieval came back with nothing useful.

Because the default behavior there is catastrophic. The model gets a handful of loosely related chunks, and it does what language models do: it writes something fluent and plausible from whatever it was given. No hedging, no signal that this one is different from the ninety-nine before it. The user has no way to tell.

I've built two systems where this mattered enough to design around: a RAG assistant answering insurance policy questions over chat and voice, and a governance layer for AI in a regulated financial setting. In both, the same conclusion held. **A confident wrong answer costs more than a refusal, and the gap isn't close.**

## The cost is asymmetric, and most teams price it wrong

Think about what each failure actually costs you.

A refusal costs one round trip. The user is mildly annoyed, asks a colleague, moves on. Your assistant looks limited.

A confident wrong answer costs the user acting on it. Then it costs someone discovering the error downstream — maybe days later, maybe after a decision was made. Then it costs the investigation into how it happened. Then, and this is the part that kills the project, it costs the trust of everyone who hears the story. Nobody on that team ever fully believes the assistant again. They start double-checking every answer, at which point the assistant is worse than useless: it's a slower path to the same information plus an audit step.

I've watched a project get quietly switched off two months after launch for exactly this reason. Not because accuracy was low overall — it was fine, better than 80% — but because three bad answers in the first week taught the team that the tool couldn't be trusted unverified. And an assistant you have to verify is a tax, not a tool.

So the design target isn't maximizing average accuracy. It's minimizing unflagged errors. Those are different objectives and they pull you in different directions.

## Don't ask the model how confident it is

The obvious implementation is to ask the LLM to rate its own confidence, or to instruct it to say "I don't know" when unsure. Both are unreliable, for the same reason: the model doesn't have access to the information you need.

The model sees the chunks you handed it. From inside that context, it cannot distinguish "these chunks are the authoritative answer" from "these chunks were the least-bad of a bad retrieval." Nothing in the prompt tells it that the top similarity score was 0.31. It sees text about a vaguely related topic and reasonably infers that you gave it that text because it was relevant.

Self-reported confidence scores from LLMs are also poorly calibrated in general, and they're especially poor in exactly the ambiguous region you care about. You'll get 0.85 for both a solid answer and a confabulation.

Prompt-based instructions ("if the context does not contain the answer, say you don't know") help somewhat and are worth including. But they fail on the hard cases — partial matches, adjacent-but-wrong clauses, superseded versions of a policy — which are the cases most likely to cause real damage.

**The confidence signal you want lives in the retrieval layer, not the generation layer.** It's a number you already have, and you're probably throwing it away.

## Put the gate before generation

The retrieval step produces scores. If you're doing hybrid search with a reranker, the reranker's score for the top document is a much better proxy for "do we actually have the answer" than anything the model will tell you afterward.

So the gate goes there:

```python
from langchain_core.tools import tool

CONFIDENCE_FLOOR = 0.45  # tuned, see below

@tool(response_format="content_and_artifact")
def search_policy_docs(query: str):
    """Search the policy library. Returns text and source documents."""
    candidates = hybrid_retriever.invoke(query)          # BM25 + dense
    ranked = reranker.rank(query, candidates, top_k=4)

    if not ranked or ranked[0].score < CONFIDENCE_FLOOR:
        return (
            "NO_CONFIDENT_MATCH: The document library does not contain a "
            "clear answer to this question. Tell the user you don't have "
            "a reliable answer and offer to route the question to a human. "
            "Do not attempt to answer from general knowledge.",
            [],
        )

    text = "\n\n".join(
        f"[{d.metadata['source']} §{d.metadata['section']}]\n{d.page_content}"
        for d in ranked
    )
    return text, ranked
```

Two things worth noting about this shape.

First, the refusal path returns an *instruction*, not empty content. If you return nothing, a capable model will often answer from parametric knowledge — which is the exact behavior you're trying to prevent. You have to tell it explicitly what to do instead.

Second, `response_format="content_and_artifact"` gives you the source documents alongside the serialized text. The model sees the text; your application layer sees the documents. That's what lets you render citations in the UI and lets you log which chunks produced which answer. You want that log the first time someone asks why the system said what it said.

## The threshold is meaningless without negative examples

Here's the part that most evaluation sets miss.

Teams build an eval set of maybe fifty real questions with known-correct answers, measure accuracy, tune, ship. That set tells you nothing about your refusal behavior, because every question in it is answerable. You've measured one half of the system.

To tune a confidence floor you need questions that *should* be refused:

- Questions about topics genuinely not in the corpus
- Questions about a neighboring topic that retrieves plausible-looking but wrong chunks (the dangerous category)
- Questions whose answer exists but only in a superseded document version
- Underspecified questions where the correct response is to ask for clarification
- Questions the user shouldn't have access to, if you have per-user scoping

Now you have two numbers to trade off. Raise the floor and you refuse more real questions (annoying, visible, cheap). Lower it and you answer more unanswerable ones (dangerous, invisible, expensive). Because the costs are asymmetric, you should deliberately tune toward over-refusal. I aim for something like a 5% false-refusal rate before I'll accept a 1% unflagged-error rate — and I'd take a worse trade than that in a regulated domain.

You cannot make this tradeoff at all without the negative set. If you only have answerable questions, every threshold change looks like pure loss.

## The escalation path is the actual feature

One more thing, and it's less about retrieval than about product.

"I don't know" on its own is a dead end, and users experience it as failure. "I don't have a reliable answer for that — want me to send it to the compliance team?" is a different experience entirely. Same underlying refusal, completely different perceived competence.

So build the handoff: route to a human, file a ticket, or at minimum surface the nearest documents so the user can judge for themselves. And log every refusal with the query. That log is the highest-value artifact the system produces in its first month, because it's a ranked list of gaps in your documentation, written by your users. Half the entries usually turn out to be things the corpus *should* cover and doesn't.

Fix those, and your refusal rate drops without touching the threshold.

## What to take from this

If you're building on top of retrieval, the ordering I'd suggest:

1. **Gate on retrieval scores, not model self-assessment.** The signal exists upstream. Use it.
2. **Return an explicit instruction on the refusal path**, or the model will answer from memory.
3. **Put unanswerable questions in your eval set.** Without them you can't tune the gate at all.
4. **Tune toward over-refusal.** The costs are asymmetric; your threshold should be too.
5. **Ship the escalation path with the refusal.** It converts a failure into a routing decision.

None of this makes your good answers better. It makes your bad answers visible, which is what determines whether anyone is still using the thing in month three.

---

**About the author** — SungSim Yang is a backend engineer with seven years in Java and Python. He currently works on a global telecom BSS platform, building order lifecycle services across microservices, Kafka event pipelines, and Kubernetes. Before that he built corporate valuation systems at a securities pricing firm and the Korea Exchange index platform. CKA and AWS Certified Developer — Associate. Based in Seoul.
