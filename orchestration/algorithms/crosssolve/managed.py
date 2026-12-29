"""Managed CrossSolve entry point and admission contract."""
import math
from pathlib import Path

from xgovernor_tasks.common.imports import dependency_imports
from xgovernor_algorithm_common.bridge import managed

with dependency_imports(managed.parameter_error if __name__ == "__main__" else None):
    import jsonschema
    from .prompts import profiles
    from xgovernor_algorithm_common.catalog import ALGORITHMS, config_schema
    from xgovernor_algorithm_common.engine.strategy import BenchmarkStrategy
    from xgovernor_sdk.protocol import CAPABILITIES, PluginManifest
    from xgovernor_sdk.stdio_transport import StdioTransport
    from .executor import CrossSolve

ROOT = Path(__file__).parent
SPEC = ALGORITHMS["crosssolve"]
SCHEMA = config_schema(ROOT / "resources/run-config-v1.schema.json", "crosssolve")
DEFAULTS = {k: v["default"] for k, v in SCHEMA["properties"].items() if "default" in v}
REQUIRED = ("snapshot", "fork", "agent_turn", "release", "exec", "file_read", "file_write", "diff")
MANIFEST = PluginManifest("crosssolve", "1.0.0", ("/crosssolve",), required_capabilities=REQUIRED,
                          optional_capabilities=tuple(sorted(CAPABILITIES.difference(REQUIRED))))


def validate_parameters(parameters):
    result = managed.validate_parameters(DEFAULTS | parameters, SCHEMA, DEFAULTS)
    if not math.isfinite(result["entropy_weight"]):
        raise ValueError("entropy_weight must be finite")
    return result


def normalize_parameters(layers):
    return validate_parameters({key: value for layer in layers for key, value in layer.items()})


def runtime():
    return dict(manifest=MANIFEST, version=SPEC["version"], schema=SCHEMA,
                validate=validate_parameters, profiles=profiles(),
                validator=managed.load_validator(ROOT / "resources/events-v1.schema.json"),
                strategy_type=BenchmarkStrategy, executor_type=CrossSolve)


def main():
    managed.serve(**runtime(), transport=StdioTransport())


if __name__ == "__main__":
    managed.validate_stdin(normalize_parameters)
