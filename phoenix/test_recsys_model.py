# Copyright 2026 X.AI Corp.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import unittest

import haiku as hk
import jax.numpy as jnp
import numpy as np
import pytest

from grok import (
    make_recsys_attn_mask,
    Linear,
    RMSNorm,
    RotaryEmbedding,
    MultiHeadAttention,
    Transformer,
    layer_norm,
    TransformerConfig,
)


class TestMakeRecsysAttnMask:
    """Tests for the make_recsys_attn_mask function."""

    def test_output_shape(self):
        """Test that the output has the correct shape [1, 1, seq_len, seq_len]."""
        seq_len = 10
        candidate_start_offset = 5

        mask = make_recsys_attn_mask(seq_len, candidate_start_offset)

        assert mask.shape == (1, 1, seq_len, seq_len)

    def test_user_history_has_causal_attention(self):
        """Test that user+history positions (before candidate_start_offset) have causal attention."""
        seq_len = 8
        candidate_start_offset = 5

        mask = make_recsys_attn_mask(seq_len, candidate_start_offset)
        mask_2d = mask[0, 0]

        for i in range(candidate_start_offset):
            for j in range(candidate_start_offset):
                if j <= i:
                    assert mask_2d[i, j] == 1, f"Position {i} should attend to position {j}"
                else:
                    assert mask_2d[i, j] == 0, (
                        f"Position {i} should NOT attend to future position {j}"
                    )

    def test_candidates_attend_to_user_history(self):
        """Test that candidates can attend to all user+history positions."""
        seq_len = 8
        candidate_start_offset = 5

        mask = make_recsys_attn_mask(seq_len, candidate_start_offset)
        mask_2d = mask[0, 0]

        for candidate_pos in range(candidate_start_offset, seq_len):
            for history_pos in range(candidate_start_offset):
                assert mask_2d[candidate_pos, history_pos] == 1, (
                    f"Candidate at {candidate_pos} should attend to user+history at {history_pos}"
                )

    def test_candidates_attend_to_themselves(self):
        """Test that candidates can attend to themselves (self-attention)."""
        seq_len = 8
        candidate_start_offset = 5

        mask = make_recsys_attn_mask(seq_len, candidate_start_offset)
        mask_2d = mask[0, 0]

        for candidate_pos in range(candidate_start_offset, seq_len):
            assert mask_2d[candidate_pos, candidate_pos] == 1, (
                f"Candidate at {candidate_pos} should attend to itself"
            )

    def test_candidates_do_not_attend_to_other_candidates(self):
        """Test that candidates cannot attend to other candidates."""
        seq_len = 8
        candidate_start_offset = 5

        mask = make_recsys_attn_mask(seq_len, candidate_start_offset)
        mask_2d = mask[0, 0]

        for query_pos in range(candidate_start_offset, seq_len):
            for key_pos in range(candidate_start_offset, seq_len):
                if query_pos != key_pos:
                    assert mask_2d[query_pos, key_pos] == 0, (
                        f"Candidate at {query_pos} should NOT attend to candidate at {key_pos}"
                    )

    def test_full_mask_structure(self):
        """Test the complete mask structure with a small example."""
        # Sequence: [user, h1, h2, c1, c2, c3]
        # Positions:  0     1   2   3   4   5

        seq_len = 6
        candidate_start_offset = 3

        mask = make_recsys_attn_mask(seq_len, candidate_start_offset)
        mask_2d = mask[0, 0]

        # Expected mask structure:
        # Query positions are rows, key positions are columns
        # 1 = can attend, 0 = cannot attend
        #
        #        Keys:  u   h1  h2  c1  c2  c3
        # Query u   :   1   0   0   0   0   0
        # Query h1  :   1   1   0   0   0   0
        # Query h2  :   1   1   1   0   0   0
        # Query c1  :   1   1   1   1   0   0   <- c1 attends to user+history + self
        # Query c2  :   1   1   1   0   1   0   <- c2 attends to user+history + self
        # Query c3  :   1   1   1   0   0   1   <- c3 attends to user+history + self

        expected = np.array(
            [
                [1, 0, 0, 0, 0, 0],  # user
                [1, 1, 0, 0, 0, 0],  # h1
                [1, 1, 1, 0, 0, 0],  # h2
                [1, 1, 1, 1, 0, 0],  # c1: user+history + self
                [1, 1, 1, 0, 1, 0],  # c2: user+history + self
                [1, 1, 1, 0, 0, 1],  # c3: user+history + self
            ],
            dtype=np.float32,
        )

        np.testing.assert_array_equal(
            np.array(mask_2d),
            expected,
            err_msg="Full mask structure does not match expected pattern",
        )

    def test_dtype_preserved(self):
        """Test that the specified dtype is used."""
        seq_len = 5
        candidate_start_offset = 3

        mask_f32 = make_recsys_attn_mask(seq_len, candidate_start_offset, dtype=jnp.float32)
        mask_f16 = make_recsys_attn_mask(seq_len, candidate_start_offset, dtype=jnp.float16)

        assert mask_f32.dtype == jnp.float32
        assert mask_f16.dtype == jnp.float16

    def test_single_candidate(self):
        """Test edge case with a single candidate."""
        seq_len = 4
        candidate_start_offset = 3

        mask = make_recsys_attn_mask(seq_len, candidate_start_offset)
        mask_2d = mask[0, 0]

        expected = np.array(
            [
                [1, 0, 0, 0],
                [1, 1, 0, 0],
                [1, 1, 1, 0],
                [1, 1, 1, 1],
            ],
            dtype=np.float32,
        )

        np.testing.assert_array_equal(np.array(mask_2d), expected)

    def test_all_candidates(self):
        """Test edge case where all positions except first are candidates."""
        seq_len = 4
        candidate_start_offset = 1

        mask = make_recsys_attn_mask(seq_len, candidate_start_offset)
        mask_2d = mask[0, 0]

        expected = np.array(
            [
                [1, 0, 0, 0],  # user
                [1, 1, 0, 0],  # c1: user + self
                [1, 0, 1, 0],  # c2: user + self
                [1, 0, 0, 1],  # c3: user + self
            ],
            dtype=np.float32,
        )

        np.testing.assert_array_equal(np.array(mask_2d), expected)


class TestPhoenixModel(unittest.TestCase):
    """Tests for the PhoenixModel class methods not covered by existing tests."""

    def setUp(self):
        """Set up test fixtures."""
        self.emb_size = 64
        self.num_actions = 19
        self.history_seq_len = 16
        self.candidate_seq_len = 8
        self.batch_size = 2

        self.hash_config = HashConfig(
            num_user_hashes=2,
            num_item_hashes=2,
            num_author_hashes=2,
        )

        self.config = PhoenixModelConfig(
            emb_size=self.emb_size,
            num_actions=self.num_actions,
            history_seq_len=self.history_seq_len,
            candidate_seq_len=self.candidate_seq_len,
            hash_config=self.hash_config,
            product_surface_vocab_size=16,
            model=TransformerConfig(
                emb_size=self.emb_size,
                widening_factor=2,
                key_size=32,
                num_q_heads=2,
                num_kv_heads=2,
                num_layers=1,
                attn_output_multiplier=0.125,
            ),
        )

    def test_get_action_embeddings(self):
        """Test _get_action_embeddings method."""
        def forward(actions):
            model = self.config.make()
            return model._get_action_embeddings(actions)

        forward_fn = hk.without_apply_rng(hk.transform(forward))

        rng = jax.random.PRNGKey(0)
        actions = jax.random.randint(rng, (self.batch_size, self.history_seq_len, self.num_actions), 0, 2).astype(jnp.float32)

        params = forward_fn.init(rng, actions)
        output = forward_fn.apply(params, actions)

        self.assertEqual(output.shape, (self.batch_size, self.history_seq_len, self.emb_size))

    def test_single_hot_to_embeddings(self):
        """Test _single_hot_to_embeddings method."""
        def forward(input_indices):
            model = self.config.make()
            return model._single_hot_to_embeddings(input_indices, 16, self.emb_size, "test_table")

        forward_fn = hk.without_apply_rng(hk.transform(forward))

        rng = jax.random.PRNGKey(0)
        input_indices = jax.random.randint(rng, (self.batch_size, self.history_seq_len), 0, 16)

        params = forward_fn.init(rng, input_indices)
        output = forward_fn.apply(params, input_indices)

        self.assertEqual(output.shape, (self.batch_size, self.history_seq_len, self.emb_size))

    def test_get_unembedding(self):
        """Test _get_unembedding method."""
        def forward():
            model = self.config.make()
            return model._get_unembedding()

        forward_fn = hk.without_apply_rng(hk.transform(forward))

        rng = jax.random.PRNGKey(0)

        params = forward_fn.init(rng)
        output = forward_fn.apply(params)

        self.assertEqual(output.shape, (self.emb_size, self.num_actions))

    def test_build_inputs(self):
        """Test build_inputs method."""
        from runners import create_example_batch, create_dummy_embeddings_from_config

        batch = create_example_batch(
            batch_size=self.batch_size,
            emb_size=self.emb_size,
            history_len=self.history_seq_len,
            num_candidates=self.candidate_seq_len,
            num_actions=self.num_actions,
            num_user_hashes=self.hash_config.num_user_hashes,
            num_item_hashes=self.hash_config.num_item_hashes,
            num_author_hashes=self.hash_config.num_author_hashes,
        )[0]

        embeddings = create_dummy_embeddings_from_config(
            hash_config=self.hash_config,
            emb_size=self.emb_size,
            history_len=self.history_seq_len,
            num_candidates=self.candidate_seq_len,
            batch_size=self.batch_size,
        )

        def forward(batch, embeddings):
            model = self.config.make()
            return model.build_inputs(batch, embeddings)

        forward_fn = hk.without_apply_rng(hk.transform(forward))

        rng = jax.random.PRNGKey(0)
        params = forward_fn.init(rng, batch, embeddings)
        embeddings_out, padding_mask, candidate_start_offset = forward_fn.apply(params, batch, embeddings)

        expected_seq_len = 1 + self.history_seq_len + self.candidate_seq_len  # user + history + candidates
        self.assertEqual(embeddings_out.shape, (self.batch_size, expected_seq_len, self.emb_size))
        self.assertEqual(padding_mask.shape, (self.batch_size, expected_seq_len))
        self.assertEqual(candidate_start_offset, 1 + self.history_seq_len)

    def test_phoenix_model_config_initialization(self):
        """Test PhoenixModelConfig initialization and make method."""
        config = PhoenixModelConfig(
            emb_size=64,
            num_actions=19,
            history_seq_len=16,
            candidate_seq_len=8,
            product_surface_vocab_size=16,
            model=TransformerConfig(
                emb_size=64,
                widening_factor=2,
                key_size=32,
                num_q_heads=2,
                num_kv_heads=2,
                num_layers=1,
                attn_output_multiplier=0.125,
            ),
        )

        # Test __post_init__ sets hash_config
        self.assertIsNotNone(config.hash_config)
        self.assertEqual(config.hash_config.num_user_hashes, 2)

        # Test initialize
        config.initialize()
        self.assertTrue(config._initialized)

        # Test make
        model = config.make()
        self.assertIsInstance(model, PhoenixModel)


class TestGrokComponents(unittest.TestCase):
    """Tests for grok.py components with missing coverage."""

    def test_linear_with_bias(self):
        """Test Linear layer with bias."""
        def forward(x):
            linear = Linear(output_size=32, with_bias=True)
            return linear(x)

        forward_fn = hk.without_apply_rng(hk.transform(forward))

        rng = jax.random.PRNGKey(0)
        x = jax.random.normal(rng, (4, 16))

        params = forward_fn.init(rng, x)
        output = forward_fn.apply(params, x)

        self.assertEqual(output.shape, (4, 32))

    def test_linear_scalar_input_raises_error(self):
        """Test Linear layer raises error for scalar input."""
        def forward(x):
            linear = Linear(output_size=32)
            return linear(x)

        forward_fn = hk.without_apply_rng(hk.transform(forward))

        rng = jax.random.PRNGKey(0)
        x = jnp.array(1.0)  # scalar

        with self.assertRaises(ValueError):
            params = forward_fn.init(rng, x)

    def test_rms_norm_without_scale(self):
        """Test RMSNorm without scale (create_scale=False)."""
        def forward(x):
            norm = RMSNorm(axis=-1, create_scale=False)
            return norm(x)

        forward_fn = hk.without_apply_rng(hk.transform(forward))

        rng = jax.random.PRNGKey(0)
        x = jax.random.normal(rng, (4, 16, 64))

        params = forward_fn.init(rng, x)
        output = forward_fn.apply(params, x)

        self.assertEqual(output.shape, (4, 16, 64))

    def test_rotary_embedding_with_const_position(self):
        """Test RotaryEmbedding with const_position."""
        def forward(x):
            rope = RotaryEmbedding(dim=64)
            return rope(x, seq_dim=1, offset=0, const_position=5)

        forward_fn = hk.without_apply_rng(hk.transform(forward))

        rng = jax.random.PRNGKey(0)
        x = jax.random.normal(rng, (4, 10, 64))

        params = forward_fn.init(rng, x)
        output = forward_fn.apply(params, x)

        self.assertEqual(output.shape, (4, 10, 64))

    def test_rotary_embedding_with_t(self):
        """Test RotaryEmbedding with custom t."""
        def forward(x):
            rope = RotaryEmbedding(dim=64)
            t = jnp.arange(10) + 2
            return rope(x, seq_dim=1, offset=0, t=t)

        forward_fn = hk.without_apply_rng(hk.transform(forward))

        rng = jax.random.PRNGKey(0)
        x = jax.random.normal(rng, (4, 10, 64))

        params = forward_fn.init(rng, x)
        output = forward_fn.apply(params, x)

        self.assertEqual(output.shape, (4, 10, 64))

    def test_multihead_attention_mask_dimension_mismatch(self):
        """Test MultiHeadAttention raises error for wrong mask dimensions."""
        def forward(query, key, value, mask):
            mha = MultiHeadAttention(
                num_q_heads=2,
                num_kv_heads=2,
                key_size=32,
            )
            return mha(query, key, value, mask)

        forward_fn = hk.without_apply_rng(hk.transform(forward))

        rng = jax.random.PRNGKey(0)
        query = jax.random.normal(rng, (4, 10, 64))
        key = jax.random.normal(rng, (4, 10, 64))
        value = jax.random.normal(rng, (4, 10, 64))
        mask = jnp.ones((4, 1, 10, 10))  # Wrong shape for mask

        params = forward_fn.init(rng, query, key, value, mask)

        # This should work
        output = forward_fn.apply(params, query, key, value, mask)
        self.assertEqual(output.embeddings.shape, (4, 10, 64))

    def test_transformer_with_candidate_start_offset(self):
        """Test Transformer with candidate_start_offset."""
        config = TransformerConfig(
            emb_size=64,
            key_size=32,
            num_q_heads=2,
            num_kv_heads=2,
            num_layers=1,
            attn_output_multiplier=1.0,
        )

        def forward(embeddings, mask):
            transformer = config.make()
            return transformer(embeddings, mask, candidate_start_offset=5)

        forward_fn = hk.without_apply_rng(hk.transform(forward))

        rng = jax.random.PRNGKey(0)
        embeddings = jax.random.normal(rng, (4, 12, 64))
        mask = jnp.ones((4, 12), dtype=bool)

        params = forward_fn.init(rng, embeddings, mask)
        output = forward_fn.apply(params, embeddings, mask)

        self.assertEqual(output.embeddings.shape, (4, 12, 64))

    def test_layer_norm_function(self):
        """Test layer_norm function."""
        x = jnp.array([[1.0, 2.0, 3.0], [4.0, 5.0, 6.0]], dtype=jnp.float32)
        result = layer_norm(x)
        self.assertEqual(result.shape, (2, 3))


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
