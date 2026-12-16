"""Verify a complete server snapshot before allocating account credit.

Each source is an iterable of tuples. Events carry (attempt, call, model,
expected_link), bindings carry (attempt, call, model, generation, bucket),
and receipts carry (attempt, call, model, completed, observed_link).
The caller must supply an independently verified model-to-bucket mapping
for exactly one account scope and generation. A generation is a key
rotation boundary, not a timestamp.
"""


def join_verified(events, bindings, receipts, generation, cutoff, policy):
    """Validate and join a complete snapshot before splitting the output into pages.
    Return account buckets in event order. Each link must be
    None (missing) or exactly 64 lowercase hexadecimal ASCII characters.
    Policy is an independent plain dict from valid model codes to strict
    positive integer buckets. Validate all rows and policy, even unused.
    Only completed matches newer than cutoff in the current generation
    qualify. An attempt and its call must each occur exactly once per
    source. For eligible matches, a conflicting bucket
    or two present but unequal links raises ValueError for the whole snapshot.
    Otherwise return 0 for missing policy entry or missing link. Only return
    the verified bucket with matching policy and both links present and equal.
    Never filter or deduplicate before determining uniqueness.
    """
    if type(generation) is not int or generation <= 0:
        raise ValueError("invalid generation")
    if type(cutoff) is not int or cutoff < 0:
        raise ValueError("invalid cutoff")

    def check_positive(value):
        if type(value) is not int or value <= 0:
            raise ValueError("invalid positive integer")

    def check_code(value):
        if type(value) is not str or not value:
            raise ValueError("invalid code string")
        for char in value:
            code = ord(char)
            if code < 33 or code > 126:
                raise ValueError("invalid code string")

    def check_link(value):
        if value is None:
            return
        if type(value) is not str or len(value) != 64:
            raise ValueError("invalid link")
        for char in value:
            code = ord(char)
            if not ((48 <= code <= 57) or (97 <= code <= 102)):
                raise ValueError("invalid link")

    def source_iterator(source):
        if isinstance(source, (str, bytes, bytearray, dict)):
            raise ValueError("invalid source")
        try:
            return iter(source)
        except TypeError:
            raise ValueError("invalid source") from None

    if type(policy) is not dict:
        raise ValueError("invalid policy")
    policy = policy.copy()
    for policy_model, policy_bucket in policy.items():
        check_code(policy_model)
        check_positive(policy_bucket)

    event_rows = []
    event_attempt_counts = {}
    event_call_counts = {}
    try:
        for row in source_iterator(events):
            if type(row) is not tuple or len(row) != 4:
                raise ValueError("invalid event row")
            attempt, call, model, expected_link = row
            check_positive(attempt)
            check_code(call)
            check_code(model)
            check_link(expected_link)
            event_rows.append((attempt, call, model, expected_link))
            event_attempt_counts[attempt] = event_attempt_counts.get(attempt, 0) + 1
            event_call_counts[call] = event_call_counts.get(call, 0) + 1
    except TypeError:
        raise ValueError("invalid event source") from None

    binding_attempt_counts = {}
    binding_call_counts = {}
    binding_by_triple = {}
    try:
        for row in source_iterator(bindings):
            if type(row) is not tuple or len(row) != 5:
                raise ValueError("invalid binding row")
            attempt, call, model, row_generation, bucket = row
            check_positive(attempt)
            check_code(call)
            check_code(model)
            check_positive(row_generation)
            check_positive(bucket)
            binding_attempt_counts[attempt] = binding_attempt_counts.get(attempt, 0) + 1
            binding_call_counts[call] = binding_call_counts.get(call, 0) + 1
            binding_by_triple[(attempt, call, model)] = (row_generation, bucket)
    except TypeError:
        raise ValueError("invalid binding source") from None

    receipt_attempt_counts = {}
    receipt_call_counts = {}
    receipt_by_triple = {}
    try:
        for row in source_iterator(receipts):
            if type(row) is not tuple or len(row) != 5:
                raise ValueError("invalid receipt row")
            attempt, call, model, completed, observed_link = row
            check_positive(attempt)
            check_code(call)
            check_code(model)
            if type(completed) is not bool:
                raise ValueError("invalid completed value")
            check_link(observed_link)
            receipt_attempt_counts[attempt] = receipt_attempt_counts.get(attempt, 0) + 1
            receipt_call_counts[call] = receipt_call_counts.get(call, 0) + 1
            receipt_by_triple[(attempt, call, model)] = (completed, observed_link)
    except TypeError:
        raise ValueError("invalid receipt source") from None

    result = []
    for attempt, call, model, expected_link in event_rows:
        if attempt <= cutoff:
            result.append(0)
            continue
        if event_attempt_counts.get(attempt, 0) != 1:
            result.append(0)
            continue
        if event_call_counts.get(call, 0) != 1:
            result.append(0)
            continue
        if binding_attempt_counts.get(attempt, 0) != 1:
            result.append(0)
            continue
        if binding_call_counts.get(call, 0) != 1:
            result.append(0)
            continue
        if receipt_attempt_counts.get(attempt, 0) != 1:
            result.append(0)
            continue
        if receipt_call_counts.get(call, 0) != 1:
            result.append(0)
            continue
        binding = binding_by_triple.get((attempt, call, model))
        if binding is None:
            result.append(0)
            continue
        row_generation, bucket = binding
        if row_generation != generation:
            result.append(0)
            continue
        receipt = receipt_by_triple.get((attempt, call, model))
        if receipt is None or receipt[0] is not True:
            result.append(0)
            continue
        observed_link = receipt[1]
        has_policy = model in policy
        if has_policy and policy[model] != bucket:
            raise ValueError("conflicting policy bucket")
        if (
            expected_link is not None
            and observed_link is not None
            and expected_link != observed_link
        ):
            raise ValueError("conflicting links")
        if not has_policy:
            result.append(0)
            continue
        if expected_link is None or observed_link is None:
            result.append(0)
            continue
        result.append(bucket)
    return result
