"""Smoke run of the voice pipeline benchmark: tiny, real-time, and labelled as a simulation."""

from __future__ import annotations

import dataclasses
import json
import math
from pathlib import Path

import pytest

from bench import pipeline_bench as pb

pytestmark = pytest.mark.slow


def _small_config(out_dir: Path) -> pb.BenchConfig:
    quick = pb.LatencyProfile(
        stt_end_of_turn_ms=pb.Lognormal(60, 0.2),
        llm_first_token_ms=pb.Lognormal(80, 0.2),
        llm_inter_token_ms=pb.Lognormal(5, 0.2),
        tts_first_audio_ms=pb.Lognormal(60, 0.2),
        tts_rate=pb.Lognormal(8, 0.1),
        carrier_one_way_ms=pb.Lognormal(10, 0.2),
    )
    return pb.BenchConfig(
        sessions=2,
        turns=2,
        seed=7,
        profile=quick,
        caller_ms_per_word=60.0,
        speech_ms_per_char=8,
        turn_gap_s=0.2,
        first_turn_delay_s=0.3,
        ramp_s=0.2,
        out_dir=out_dir,
    )


async def test_two_sessions_two_turns_produce_labelled_results(tmp_path: Path) -> None:
    cfg = _small_config(tmp_path)
    result = await pb.run_benchmark(cfg)

    assert result["simulation"] is True
    assert "not production latency" in result["notice"]
    integrity = result["integrity"]
    assert integrity["sessions_failed"] == 0, integrity["session_errors"]
    assert integrity["unplanned_interruptions"] == 0
    assert result["totals"]["turns_measured"] == 4

    overhead = result["latency_ms"]["engine_overhead"]
    audio = result["latency_ms"]["endpoint_to_first_audio"]
    assert overhead is not None
    assert audio is not None
    assert audio["n"] == 4
    assert all(math.isfinite(v) for v in audio.values())
    # Engine overhead is a small remainder, not the provider delay itself.
    assert audio["p50"] > 100
    assert overhead["p50"] < audio["p50"]
    assert result["pacing"]["frames_sent"] > 0
    assert result["pacing"]["mid_utterance_stalls"] == 0
    assert result["totals"]["cpu_ms_per_turn"] > 0

    markdown = pb.render_markdown(result)
    assert markdown.startswith("# Voice pipeline benchmark (SIMULATION)")
    assert "not production latency" in markdown.splitlines()[2]

    json_path, md_path = pb.write_results(result, markdown, tmp_path / "out", "smoke")
    assert json_path.parent == md_path.parent == tmp_path / "out"
    loaded = json.loads(json_path.read_text(encoding="utf-8"))
    assert loaded["simulation"] is True
    assert "SIMULATION" in md_path.read_text(encoding="utf-8")


async def test_speculation_run_completes_every_session(tmp_path: Path) -> None:
    # With speculation on, the engine asks the model about stable interim text (a prefix of
    # the caller's turn) while the caller is still speaking; the simulated model must answer
    # those requests too. A caller speaking at 300 ms per word leaves interim text stable
    # long enough for speculation to start.
    cfg = dataclasses.replace(
        _small_config(tmp_path), sessions=1, speculation=True, caller_ms_per_word=300.0
    )
    result = await pb.run_benchmark(cfg)
    integrity = result["integrity"]
    assert integrity["sessions_failed"] == 0, integrity["session_errors"]
    assert result["totals"]["turns_measured"] == 2
    assert integrity["unplanned_interruptions"] == 0


def test_cli_reports_bad_distribution_arguments(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        pb.main(["--stt-eot", "fast"])
    assert exc.value.code == 2
    assert "MEDIAN[:SIGMA]" in capsys.readouterr().err


def test_distribution_sampling_is_deterministic_and_positive() -> None:
    import random

    dist = pb.Lognormal(100, 0.3)
    a = [dist.sample(random.Random(5)) for _ in range(3)]
    assert a == [dist.sample(random.Random(5)) for _ in range(3)]
    assert all(v > 0 for v in a)
    assert pb.Lognormal(42, 0).sample(random.Random(1)) == 42


def test_percentile_interpolates() -> None:
    assert pb.percentile([1.0, 2.0, 3.0, 4.0], 50) == 2.5
    assert pb.percentile([5.0], 99) == 5.0
    assert pb.percentile([1.0, 2.0], 100) == 2.0


def test_pacing_analysis_detects_stalls_and_ignores_the_initial_burst() -> None:
    frame = 0.02
    # Frame n is due at n * 20 ms minus the 160 ms lead: the first eight go out together, the
    # rest one per 20 ms. On schedule means no stall and no lateness.
    steady = [(0.0, 1)] * 8 + [((n - 8) * frame, 1) for n in range(8, 28)]
    stats = pb.analyze_pacing(steady, lead_ms=160)
    assert stats.stalls == 0
    assert stats.utterance_starts == 1
    assert max(stats.lateness_ms) == pytest.approx(0.0, abs=1e-6)
    late = [*steady[:-1], (steady[-1][0] + 0.005, 1)]
    assert max(pb.analyze_pacing(late, lead_ms=160).lateness_ms) == pytest.approx(5.0)
    # A gap longer than everything already queued is an underrun inside one utterance.
    stalled = [(i * frame, 1) for i in range(10)] + [(1.0 + i * frame, 1) for i in range(5)]
    assert pb.analyze_pacing(stalled, lead_ms=160).stalls == 1
    # The same gap between two utterances is just the next utterance starting.
    split = [(i * frame, 1) for i in range(10)] + [(1.0 + i * frame, 2) for i in range(5)]
    split_stats = pb.analyze_pacing(split, lead_ms=160)
    assert split_stats.stalls == 0
    assert split_stats.utterance_starts == 2
