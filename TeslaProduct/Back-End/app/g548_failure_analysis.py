from collections import Counter, defaultdict
from datetime import timedelta
from functools import lru_cache
import json
import re

from .config import PortalError
from .databricks_backup import psql
from .g548_yield import FACILITIES, REPORTING_STATIONS


DATASET = 'g548_failure_analysis'
PAGE_SIZE = 25
PARETO_LIMIT = 10
COUNT_FIELDS = {
    'test': ('failures',), 'mle': ('failures',), 'mods': ('failures',),
    'nvpt': ('first', 'adjusted', 'final'), 'sfc': ('failures',),
}


@lru_cache(maxsize=2)
def read_revision(fingerprint):
    if not re.fullmatch(r'[a-f0-9]{64}', fingerprint):
        raise RuntimeError('Invalid failure analysis revision.')
    value = psql(f"""
        SELECT convert_from(file_contents, 'UTF8')
        FROM databricks_backup.versions
        WHERE dataset = '{DATASET}' AND scope = 'G548' AND fingerprint = '{fingerprint}';
    """)
    return json.loads(value)


def read_failure_snapshot():
    fingerprint = psql(f"""
        SELECT fingerprint FROM databricks_backup.latest_versions
        WHERE dataset = '{DATASET}' AND scope = 'G548';
    """)
    return read_revision(fingerprint) if fingerprint else None


def issue_for(group_by, row, code):
    if group_by == 'code':
        return 'code:' + code['code'], code['code'] or 'Uncoded'
    number, name = row.get('testNumber', ''), row.get('testName', '')
    label = ' · '.join(part for part in (number, name) if part) or 'Unnamed test case'
    return 'test:' + json.dumps([number, name], ensure_ascii=False, separators=(',', ':')), label


def issue_overview(failures, labels, group_failures, group_attempts, case_attempts, groups, axis, group_by, focus):
    ranked = sorted(failures, key=lambda key: (-failures[key], labels[key], key))
    total = sum(failures.values())
    remaining = total
    items = []
    for key in ranked[:PARETO_LIMIT]:
        count = failures[key]
        remaining -= count
        items.append({'key': key, 'label': labels[key], 'failures': count, 'cumulativeShare': (total - remaining) / total})
    matrix_keys = ranked[:PARETO_LIMIT]
    if focus.startswith('code:') and group_by == 'code' and focus not in matrix_keys:
        matrix_keys.append(focus)
    matrix = [
        {axis: group, 'attempts': group_attempts[group], 'cells': [
            {'key': key, 'attempts': case_attempts[group, key] if group_by == 'test' else group_attempts[group],
             'failures': group_failures[group, key]}
            for key in matrix_keys]}
        for group in groups
    ]
    if remaining:
        items.append({'key': '', 'label': 'Other', 'failures': remaining, 'cumulativeShare': 1})
    return {'totalFailures': total, 'items': items}, matrix


def failure_analysis(
    end, source, stage, facility, station, program, test_case, search, test_linked, page,
    group_by='test', focus='', focus_facility='', can_drill=False, *, compare_by='facility', focus_station='',
    source_snapshot=None,
):
    if source not in COUNT_FIELDS or stage not in COUNT_FIELDS['nvpt']:
        raise PortalError(400, 'Select a supported failure source and stage.')
    if any(site and site not in FACILITIES for site in (facility, focus_facility)):
        raise PortalError(400, 'Select a G548 reporting facility.')
    if any(name and name not in REPORTING_STATIONS for name in (station, focus_station)):
        raise PortalError(400, 'Select a G548 reporting station.')
    if compare_by not in ('facility', 'station') or (compare_by == 'station' and not facility):
        raise PortalError(400, 'Select a facility before comparing stations.')
    if (len(search) > 160 or max(len(program), len(test_case)) > 512
            or len(focus) > 2048 or group_by not in ('test', 'code') or not 1 <= page <= 10000):
        raise PortalError(400, 'Invalid failure analysis filters.')
    if source != 'test' or compare_by == 'station':
        group_by = 'code'

    start = end - timedelta(weeks=8)
    weeks = {
        day.isoformat(): f'{day.isocalendar().year:04d}-W{day.isocalendar().week:02d}'
        for day in (start + timedelta(weeks=offset) for offset in range(8))
    }
    snapshot = source_snapshot if source_snapshot is not None else read_failure_snapshot()
    source_data = snapshot['sources'][source] if snapshot else {}
    source_rows = source_data.get('rows', [])
    period_rows = [row for row in source_rows if row['weekStart'] in weeks
                   and row['facility'] in FACILITIES and row['station'] in REPORTING_STATIONS]
    rows = [row for row in period_rows if (not facility or row['facility'] == facility)
            and (not station or row['station'] == station)]
    program_options = sorted({row['program'] for row in rows if row.get('program')})
    if program:
        rows = [row for row in rows if row.get('program') == program]
    test_options = sorted({row['testName'] for row in rows if row.get('testName')})
    if test_case:
        rows = [row for row in rows if row.get('testName') == test_case]
    fields = COUNT_FIELDS[source]
    failure_field = stage if source == 'nvpt' else 'failures'
    code_options = []
    if group_by == 'code':
        code_options = sorted({code['code'] for row in period_rows
                               if (not program or row.get('program') == program)
                               and (not test_case or row.get('testName') == test_case)
                               for code in row['codes'] if code[failure_field]})
    groups = (station,) if station else REPORTING_STATIONS
    if compare_by == 'facility':
        groups = (facility,) if facility else FACILITIES
    points = defaultdict(lambda: {'attempts': 0, 'failures': 0, 'unclassified': 0})
    attempts_by_context = defaultdict(int)
    group_attempts = Counter()
    case_attempts = Counter()
    issue_failures = Counter()
    issue_labels = {}
    group_failures = Counter()
    codes = {}
    for row in rows:
        site = row['facility']
        name = row['station']
        group = row[compare_by]
        group_attempts[group] += row['attempts']
        case_key = ''
        if group_by == 'test':
            case_key, case_label = issue_for(group_by, row, None)
            case_attempts[group, case_key] += row['attempts']
        in_focus = (not focus_facility or site == focus_facility) and (not focus_station or name == focus_station)
        in_focus = in_focus and (not focus or group_by == 'code' or case_key == focus)
        key = (
            site, name, row.get('partNumber', ''), row.get('program', ''), row.get('flow', ''),
            row.get('testName', ''), row.get('testNumber', ''),
        )
        if in_focus:
            point = points[row['weekStart'], group]
            point['attempts'] += row['attempts']
            point['unclassified'] += row.get('unclassified', 0)
            if not focus or group_by == 'test':
                point['failures'] += row[failure_field]
            attempts_by_context[key] += row['attempts']
        for code in row['codes']:
            item, label = (case_key, case_label) if group_by == 'test' else issue_for(group_by, row, code)
            count = code[failure_field]
            if count:
                issue_failures[item] += count
                group_failures[group, item] += count
                issue_labels[item] = label
            if not in_focus or (focus and focus != item):
                continue
            if focus and group_by == 'code':
                point['failures'] += count
            code_key = (*key, code['code'], code.get('testNumber', key[-1]), code.get('testSuite', ''))
            if code_key not in codes:
                codes[code_key] = dict.fromkeys(fields, 0)
            record = codes[code_key]
            failure_at = code.get('latestFailureUs', 0)
            if failure_at >= record.get('latestFailureUs', 0) and failure_at:
                record['latestFailureUs'] = failure_at
                record['description'] = code.get('description', '')
                record.pop('evidence', None)
                if can_drill and code.get('evidence'):
                    record['evidence'] = code['evidence']
            elif not failure_at and code.get('description'):
                record['description'] = code['description']
            for name in fields:
                record[name] += code[name]

    needle = search.strip().casefold()
    errors = []
    for code_key, totals in codes.items():
        site, name, part_number, test_program, flow, test_name, _, code, test_number, test_suite = code_key
        if not totals[failure_field] or (test_linked and not test_number):
            continue
        description = totals.get('description', '')
        context = ' '.join((code or 'uncoded', part_number, test_program, flow, test_name, test_number, test_suite, description))
        if needle and needle not in context.casefold():
            continue
        errors.append({
            'facility': site, 'station': name, 'code': code, 'testNumber': test_number, 'testSuite': test_suite,
            'partNumber': part_number, 'program': test_program, 'flow': flow, 'testName': test_name,
            'attempts': attempts_by_context[code_key[:-3]], **totals,
        })
    errors.sort(key=lambda row: (not bool(row['testNumber']), -row[failure_field],
                                 row['facility'], row['station'], row['program'], row['code']))
    page_count = max(1, (len(errors) + PAGE_SIZE - 1) // PAGE_SIZE)
    page = min(page, page_count)
    offset = (page - 1) * PAGE_SIZE
    pareto, heatmap = issue_overview(
        issue_failures, issue_labels, group_failures, group_attempts, case_attempts, groups, compare_by, group_by, focus,
    )
    return {
        'available': snapshot is not None and source_data.get('available', True),
        'unavailableReason': source_data.get('unavailableReason'),
        'sourceCutoff': snapshot['cutoff'] if snapshot else None,
        'coverage': source_data.get('coverage'),
        'sourceTable': source_data.get('sourceTable'),
        'weekIds': list(weeks.values()), 'stations': REPORTING_STATIONS, 'programs': program_options, 'tests': test_options,
        'pareto': pareto, 'heatmap': heatmap, 'errorCodes': code_options,
        'points': [{'weekId': weeks[day], compare_by: group, **totals}
                   for (day, group), totals in sorted(points.items()) if totals['attempts'] or totals['unclassified']],
        'errors': errors[offset:offset + PAGE_SIZE], 'errorCount': len(errors),
        'page': page, 'pageCount': page_count,
    }
