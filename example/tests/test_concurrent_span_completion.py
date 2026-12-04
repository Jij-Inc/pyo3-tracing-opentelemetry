"""Exercise the first bridge call from Python threads in a fresh interpreter."""

import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, get_ident

import pytest
from opentelemetry import trace

import example_module


@pytest.mark.parametrize("provider", ["unconfigured", "collecting"])
def test_concurrent_span_completion(provider):
    subprocess.run([sys.executable, __file__, provider], check=True, timeout=30)


def run_workers(call):
    start = Barrier(2)

    def worker(index):
        start.wait()
        call(index)

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(worker, range(2)))


def run_with_collector():
    from opentelemetry.sdk.trace import ReadableSpan, SpanProcessor, TracerProvider

    callbacks = Barrier(2)
    received: list[tuple[int, ReadableSpan]] = []

    class Collector(SpanProcessor):
        def on_end(self, span: ReadableSpan):
            if span.name == "process_request":
                # Both attached Rust callers must be able to enter Python on_end.
                callbacks.wait()
                received.append((get_ident(), span))

    provider = TracerProvider()
    provider.add_span_processor(Collector())
    trace.set_tracer_provider(provider)
    tracer = provider.get_tracer("test")

    def call(index):
        with tracer.start_as_current_span(f"parent-{index}") as parent:
            context = parent.get_span_context()
            example_module.traced_with_attributes(str(index), 1)
            # Check delivery before the caller returns or the provider is flushed.
            (child,) = [span for thread, span in received if thread == get_ident()]
            assert child.attributes and child.attributes["name"] == str(index)
            assert child.parent and child.parent.span_id == context.span_id
            assert child.parent.trace_id == context.trace_id
            assert child.parent.trace_state == context.trace_state
            assert child.parent.is_remote == context.is_remote
            # The Rust W3C propagator carries the sampled bit from trace-flags.
            assert child.parent.trace_flags.sampled == context.trace_flags.sampled
            assert child.context and child.context.trace_id == context.trace_id
            assert child.context.trace_flags.sampled

    run_workers(call)
    assert len(received) == 2


if __name__ == "__main__":
    if sys.argv[1] == "unconfigured":
        assert isinstance(trace.get_tracer_provider(), trace.ProxyTracerProvider)
        run_workers(lambda index: example_module.traced_with_attributes(str(index), 1))
    else:
        run_with_collector()
