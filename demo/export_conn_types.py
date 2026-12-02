"""Print Airflow's built-in connection types as JSON, for src/logic/conn_types.json.

Run against the demo, read-only:
  docker compose -p airbud-demo exec -T webserver python - < demo/export_conn_types.py > src/logic/conn_types.json
"""
import json
import logging
import warnings

warnings.filterwarnings("ignore")
logging.disable(logging.CRITICAL)

from airflow.providers_manager import ProvidersManager

pm = ProvidersManager()


def blank(field_class):
    name = field_class.__name__
    if "Boolean" in name:
        return False
    if "Integer" in name or "Decimal" in name or "Float" in name:
        return None
    return ""


def example_object(conn_type):
    text = (pm.field_behaviours.get(conn_type) or {}).get("placeholders", {}).get("extra")
    try:
        value = json.loads(text)
    except (TypeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


fields = {}
for key, info in pm.connection_form_widgets.items():
    kwargs = info.field.kwargs
    default = kwargs["default"] if "default" in kwargs else blank(info.field.field_class)
    if callable(default):
        default = blank(info.field.field_class)
    fields.setdefault(key.split("__")[1], {})[info.field_name] = default

out = []
for conn_type, hook in sorted(pm.hooks.items()):
    if hook is None or not hook.hook_name:
        continue
    example = example_object(conn_type)
    sample = None
    if conn_type in fields:
        sample = dict(fields[conn_type])
        for key, value in (example or {}).items():
            sample[key] = value
    elif example is not None:
        sample = example
    out.append(
        {
            "id": conn_type,
            "name": hook.hook_name,
            "sample": None if sample is None else json.dumps(sample, indent=2),
        }
    )

print(json.dumps(out, indent=1))
