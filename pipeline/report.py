"""report.md: the run summary a person reads afterwards (what was collected, what broke, how it was fixed)."""

from pipeline.util import human_duration, iso_to_ts

ICON = {'succeeded': 'OK', 'partial': 'PARTIAL', 'failed': 'FAILED', 'cancelled': 'CANCELLED', 'blocked': 'NEEDS YOU',
        'queued': 'queued', 'running': 'running', 'retry_wait': 'retrying'}


def render_report(state, manifests):
    tasks = [state['tasks'][task_id] for task_id in state['task_order']]
    names = {name: manifest['display_name'] for name, manifest in manifests.items()}
    started, finished = iso_to_ts(state['created_at']), iso_to_ts(state.get('finished_at'))
    merge = state.get('merge') or {}
    lines = [f'# Run {state["run_id"]}', '',
             f'- Status: **{state["status"]}**',
             f'- Started: {state["created_at"]}' + (f' — finished {state["finished_at"]} '
                                                    f'({human_duration(finished - started)})' if finished else ''),
             f'- Topics: {", ".join(state["topics"])}',
             f'- Restarts of the control plane: {state.get("restarts", 0)}', '']
    if merge.get('outputs'):
        lines += ['## Output', '']
        counts = {'comments': merge.get('rows'), 'posts': merge.get('post_rows')}
        for kind, path in merge['outputs'].items():
            rows = counts.get(kind)
            lines.append(f'- {kind}: `{path}`' + (f' ({rows:,} rows)' if isinstance(rows, int) else ''))
        lines.append('')
    lines += ['## Tasks', '', '| Topic | Platform | Result | Comments | Attempts |', '|---|---|---|---:|---:|']
    for task in tasks:
        rows = (task.get('rows') or {}).get('comments')
        lines.append(f'| {task["topic"]} | {names.get(task["platform"], task["platform"])} | {ICON.get(task["state"], task["state"])}'
                     f'{" — " + task["state_reason"] if task.get("state_reason") else ""} | '
                     f'{rows if rows is not None else "-"} | {task.get("claims", 0)} |')
    incidents = [state['incidents'][incident_id] for incident_id in state.get('incident_order', [])]
    if incidents:
        lines += ['', '## Incidents', '']
        for incident in incidents:
            diagnosis = incident['diagnosis']
            lines += [f'### {incident["incident_id"]} · {names.get(incident["platform"], incident["platform"])} · '
                      f'{diagnosis["title"]} ({diagnosis["severity"]}, {incident["status"]})', '',
                      f'- Seen {incident["count"]}x, first {incident["created_at"]}, last {incident["updated_at"]}; '
                      f'topics: {", ".join(incident.get("topics") or []) or "-"}',
                      f'- Diagnosed by: {diagnosis.get("source")}{" (" + diagnosis["rule_id"] + ")" if diagnosis.get("rule_id") else ""}',
                      f'- What happened: {diagnosis["explanation"]}']
            if diagnosis.get('frame') and 'traceback' not in diagnosis.get('frame', ''):
                lines.append(f'- Where: {diagnosis["frame"]}')
            lines.append('- Fix:')
            lines += [f'  {number}. {step}' for number, step in enumerate(diagnosis.get('fix') or [], 1)]
            if incident.get('action_taken'):
                lines.append(f'- Automatic action: {incident["action_taken"]}')
            if incident.get('resolution'):
                lines.append(f'- Resolution: {incident["resolution"]}')
            if diagnosis.get('exception'):
                lines += ['', '```', diagnosis['exception'][:800], '```']
            lines.append('')
    if merge.get('warnings'):
        lines += ['## Merge warnings', ''] + [f'- {warning}' for warning in merge['warnings']] + ['']
    return '\n'.join(lines) + '\n'
