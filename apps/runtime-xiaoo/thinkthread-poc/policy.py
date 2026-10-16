"""Sealed launch-time policy sequence for the experimental worker bridge."""
import copy


def validate_role(role):
    if not isinstance(role, dict) or set(role) != {
        'system_prompt', 'max_turns', 'tools_enabled', 'allow_interaction'
    }:
        raise ValueError('unsupported role policy')
    if (not isinstance(role['system_prompt'], str)
            or len(role['system_prompt'].encode()) > 65536
            or type(role['max_turns']) is not int
            or not 1 <= role['max_turns'] <= 1000
            or type(role['tools_enabled']) is not bool
            or role['allow_interaction'] is not False):
        raise ValueError('unsupported role policy')
    return copy.deepcopy(role)


def bind_policy(record, config):
    if record.get('pending_turn') is not None:
        raise ValueError('uncommitted conversation requires checkpoint recovery')
    if set(config) - {'llm', 'role_settings', 'step_role_settings'}:
        raise ValueError('unsupported launch policy')
    initial = validate_role(config['role_settings'])
    step = validate_role(config.get('step_role_settings', initial))
    if step['tools_enabled'] and not initial['tools_enabled']:
        raise ValueError('step policy expands tool authority')
    binding = record.get('policy_binding')
    if binding is None:
        # An unbound historical conversation has no trustworthy policy cursor.
        state = record['worker_state']['state']
        if state.get('messages') or state.get('turn_count') != 0:
            raise ValueError('unbound conversation policy')
        binding = {'initial': initial, 'step': step, 'completed_turns': 0}
        record['policy_binding'] = binding
    if (set(binding) != {'initial', 'step', 'completed_turns'}
            or binding['initial'] != initial or binding['step'] != step
            or type(binding['completed_turns']) is not int
            or not 0 <= binding['completed_turns'] < 2**64 - 1):
        raise ValueError('sealed policy mismatch')
    return binding


def for_turn(binding):
    return copy.deepcopy(binding['initial' if binding['completed_turns'] == 0 else 'step'])


def usage_evidence(response):
    event = response.get('event', {})
    usage = event.get('usage')
    fields = {'input_tokens', 'output_tokens', 'total_tokens'}
    if not isinstance(usage, dict):
        return {'quality': 'unknown', 'reason': 'missing_envelope'}
    if not fields <= set(usage) or any(type(usage[k]) is not int or usage[k] < 0 for k in fields):
        return {'quality': 'unknown', 'reason': 'missing_or_invalid_fields'}
    if usage['total_tokens'] != usage['input_tokens'] + usage['output_tokens']:
        return {'quality': 'unknown', 'reason': 'inconsistent_fields'}
    if not any(usage[k] for k in fields):
        return {'quality': 'unknown', 'reason': 'zero_without_source_presence'}
    return {'quality': 'reported_positive', 'usage': usage}
