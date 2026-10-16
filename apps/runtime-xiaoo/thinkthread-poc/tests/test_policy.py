import copy
import unittest

from policy import bind_policy, for_turn, usage_evidence


class PolicyTests(unittest.TestCase):
    def setUp(self):
        self.role = dict(system_prompt='init', max_turns=2,
                         tools_enabled=True, allow_interaction=False)
        self.config = dict(llm={}, role_settings=self.role,
                           step_role_settings=dict(self.role, system_prompt='step',
                                                   max_turns=1, tools_enabled=False))
        self.record = {'worker_state': {'state': {'turn_count': 0, 'messages': []}}}

    def test_forked_and_restored_binding_keeps_cursor_and_policy(self):
        binding = bind_policy(self.record, self.config)
        self.assertEqual(for_turn(binding), self.role)
        checkpoint = copy.deepcopy(self.record)
        binding['completed_turns'] += 1
        child = copy.deepcopy(self.record)
        self.assertEqual(for_turn(bind_policy(child, self.config)), self.config['step_role_settings'])
        self.assertEqual(for_turn(bind_policy(checkpoint, self.config)), self.role)
        self.assertEqual(binding['completed_turns'], 1)

    def test_restore_cannot_rebind_to_changed_launch_configuration(self):
        bind_policy(self.record, self.config)
        changed = copy.deepcopy(self.config)
        changed['step_role_settings']['max_turns'] = 3
        with self.assertRaises(ValueError):
            bind_policy(copy.deepcopy(self.record), changed)

    def test_unsupported_fields_and_interaction_refused_before_binding(self):
        for field, value in [('unknown', True), ('max_turns', 0),
                             ('max_turns', True), ('allow_interaction', True),
                             ('tools_enabled', 'false')]:
            config = copy.deepcopy(self.config)
            config['role_settings'][field] = value
            with self.assertRaises(ValueError):
                bind_policy(self.record, config)
            self.assertNotIn('policy_binding', self.record)

    def test_step_cannot_expand_sealed_tool_authority(self):
        self.config['role_settings']['tools_enabled'] = False
        self.config['step_role_settings']['tools_enabled'] = True
        with self.assertRaises(ValueError):
            bind_policy(self.record, self.config)

    def test_historical_unbound_conversation_is_refused(self):
        self.record['worker_state']['state']['messages'] = ['old']
        with self.assertRaises(ValueError):
            bind_policy(self.record, self.config)

    def test_pending_turn_cannot_resume_an_uncommitted_cursor(self):
        self.record['pending_turn'] = 'original-message'
        with self.assertRaises(ValueError):
            bind_policy(self.record, self.config)
        self.assertNotIn('policy_binding', self.record)

    def test_usage_missing_empty_null_and_zero_remain_unknown(self):
        for event in [{}, {'usage': {}}, {'usage': None},
                      {'usage': dict(input_tokens=0, output_tokens=0, total_tokens=0)},
                      {'usage': dict(input_tokens=None, output_tokens=1, total_tokens=1)}]:
            self.assertEqual(usage_evidence({'event': event})['quality'], 'unknown')

    def test_positive_usage_is_reported_without_estimation(self):
        usage = dict(input_tokens=2, output_tokens=3, total_tokens=5)
        self.assertEqual(usage_evidence({'event': {'usage': usage}}),
                         {'quality': 'reported_positive', 'usage': usage})
        usage['total_tokens'] = 0
        self.assertEqual(usage_evidence({'event': {'usage': usage}})['quality'], 'unknown')
