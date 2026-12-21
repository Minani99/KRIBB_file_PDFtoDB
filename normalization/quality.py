"""정규화 점검 리포트 - 정규화 중 일어난 일을 기록해 사람이 볼 곳을 알려 줌 (데이터 산출물에는 영향 없음)

- QualityTracker: core.py/projects.py가 사업 등록·페이지·표 처리 지점에서 호출해 기록
  여러 JSON을 한 normalizer로 처리하므로 모든 기록에 문서 이름(JSON 파일명 stem)을 붙임
  (pipeline.py가 set_document로 알려 줌. 알려 주지 않으면 normalizer 생성 시의 파일명)
- 출력 (save_to_csv가 함께 씀, utf-8-sig, 0건이어도 헤더)
  quality_summary.csv: 사업 1건당 1행 - 처리된 페이지 범위, 사업이 직접 만든 행 수, 문제 수
  quality_issues.csv : 문제 1건당 1행 - 심각도(오류/확인/참고) → 문서 → 페이지 순
- guess_table_kinds: 표 첫 행만 보고(페이지 종류와 무관) 예산/일정/성과 표인지 추정하는 순수 함수.
  classify_table(core.py)은 바꾸지 않고, 둘이 다르면 TABLE_UNREAD로 "탐지만" 함
"""
import csv
import logging
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, FrozenSet, Iterable, List, Optional, Tuple

from .matching import STATUS_TENTATIVE, STATUS_UNMATCHED, duplicate_plan_id_groups

logger = logging.getLogger(__name__)

SEV_ERROR = '오류'
SEV_CHECK = '확인'
SEV_INFO = '참고'
_SEV_RANK = {SEV_ERROR: 0, SEV_CHECK: 1, SEV_INFO: 2}

SUMMARY_FILE = 'quality_summary.csv'
ISSUES_FILE = 'quality_issues.csv'
SUMMARY_COLUMNS = ['NUM', 'YEAR', 'PLAN_ID', 'MATCH_STATUS', 'BIZ_NM', 'DETAIL_BIZ_NM', 'DOCUMENT', 'PAGES',
                   'BUDGET_ROWS', 'SCHEDULE_ROWS', 'PERFORMANCE_ROWS', 'ACHIEVEMENT_ROWS', 'ISSUES']
ISSUE_COLUMNS = ['SEVERITY', 'CODE', 'DOCUMENT', 'PAGE', 'TABLE_INDEX', 'PLAN_ID', 'BIZ_NM', 'MESSAGE']

KIND_NAMES = {'budget': '예산', 'schedule': '일정', 'performance': '성과'}
ROW_KINDS = ('budget', 'schedule', 'performance', 'achievement')

# 표 종류 추정 키워드 (각 모듈이 실제로 쓰는 키워드와 맞춤)
#   예산: classify_table의 '사업비'/'예산', 또는 '구분'+'실적'+'계획'
#   일정: '일정'/'분기'만 (classify_table은 '추진'도 쓰지만, 탐지용으로는 일부러 좁게 잡음 -
#         '추진실적'/'추진계획'/'추진체계'가 성과·개요 표 첫 행에 흔해 TABLE_UNREAD 오탐이 쏟아지므로)
#   성과: performance.normalize_performance_rows의 표 종류 키워드 + 특허/논문/학위
_PERFORMANCE_KEYWORDS = ('특허', '논문', '기술이전', '기술료', '국제협력', '해외연구자', '학위', '박사')
_SCHEDULE_KEYWORDS = ('일정', '분기')


def guess_table_kinds(header_text: str) -> FrozenSet[str]:
    """표 첫 행 문자열 → 그럴듯한 표 종류 집합 ({'budget', 'schedule', 'performance'}의 부분집합)

    페이지 종류를 보지 않는 순수 함수. 키워드가 여러 종류에 걸치면 여러 개를 돌려줌
    일정 근거는 classify_table보다 일부러 좁게('추진' 제외) 잡음 - '추진실적' 같은 말이 다른 표에 흔하므로
    (나중에 실제 분류로 승격할 때는 우선순위를 정해 하나를 고르면 됨)
    """
    text = (header_text or '').lower()
    kinds = set()
    if '사업비' in text or '예산' in text or ('구분' in text and '실적' in text and '계획' in text):
        kinds.add('budget')
    if any(k in text for k in _SCHEDULE_KEYWORDS):
        kinds.add('schedule')
    if any(k in text for k in _PERFORMANCE_KEYWORDS):
        kinds.add('performance')
    return frozenset(kinds)


def compress_pages(pages: Iterable) -> str:
    """페이지 번호들을 범위로 압축 ([12, 13, 14, 15, 20] → '12-15, 20')"""
    numbers = sorted({int(p) for p in pages if isinstance(p, int) or str(p).isdigit()})
    parts = []
    start = prev = None
    for n in numbers:
        if start is None:
            start = prev = n
        elif n == prev + 1:
            prev = n
        else:
            parts.append(f"{start}-{prev}" if start != prev else f"{start}")
            start = prev = n
    if start is not None:
        parts.append(f"{start}-{prev}" if start != prev else f"{start}")
    return ', '.join(parts)


def _kind_names(kinds: Iterable[str]) -> str:
    return '/'.join(KIND_NAMES[k] for k in ('budget', 'schedule', 'performance') if k in kinds)


@dataclass
class Issue:
    severity: str
    code: str
    document: str
    message: str
    page: Optional[int] = None
    table_index: Optional[int] = None
    internal_id: Optional[int] = None


class QualityTracker:
    """정규화 중 사건 기록 → 점검 리포트 (기록만 하고 정규화 데이터는 건드리지 않음)"""

    def __init__(self, document: str = ''):
        self.document = document
        self._issues: List[Issue] = []
        # 사업 내부 ID → {'document': 등록 문서, 'pages': {문서: set(페이지)}, 'rows': Counter, 'overview': bool}
        self._projects: Dict[int, Dict] = {}
        self._pages_before_project: Dict[str, List[int]] = {}
        self._no_year_documents = set()
        self.last_issue_rows: List[Dict] = []

    # ------------------------------------------------------------------
    # 기록 (core.py / projects.py에서 호출)
    # ------------------------------------------------------------------
    def set_document(self, name: str) -> None:
        """이제부터 처리할 문서 이름 (JSON 파일명 stem)"""
        self.document = name

    def _project(self, internal_id: int) -> Dict:
        if internal_id not in self._projects:
            self._projects[internal_id] = {'document': self.document, 'pages': {},
                                           'rows': Counter(), 'overview': False}
        return self._projects[internal_id]

    def project_registered(self, internal_id: int) -> None:
        self._project(internal_id)

    def page_seen(self, internal_id: int, page: int) -> None:
        self._project(internal_id)['pages'].setdefault(self.document, set()).add(page)

    def page_before_project(self, page: int) -> None:
        self._pages_before_project.setdefault(self.document, []).append(page)

    def overview_seen(self, internal_id: int) -> None:
        self._project(internal_id)['overview'] = True

    def add_rows(self, internal_id: int, kind: str, count: int) -> None:
        """사업이 직접 만든 행 수 (같은 PLAN_ID를 다른 사업과 공유해도 사업별로 따로 셈)"""
        if count:
            self._project(internal_id)['rows'][kind] += count

    def add_issue(self, severity: str, code: str, message: str, page: Optional[int] = None,
                  table_index: Optional[int] = None, internal_id: Optional[int] = None) -> None:
        self._issues.append(Issue(severity, code, self.document, message, page, table_index, internal_id))

    def table_checked(self, internal_id: int, page: int, table_index: int, page_category: Optional[str],
                      first_row: List, kind: Optional[str], row_count: int) -> None:
        """표 1개 처리 결과 점검: 다른 종류로 보이는 표를 안 읽음(TABLE_UNREAD) / 읽었는데 0건(TABLE_EMPTY)"""
        header = ' '.join(str(c) for c in first_row)
        guessed = guess_table_kinds(header)
        head = header.replace('\n', ' ')[:60]
        if guessed and kind not in guessed:
            done = f"{KIND_NAMES[kind]} 표로 처리됨" if kind else "읽지 않음"
            self.add_issue(SEV_CHECK, 'TABLE_UNREAD',
                           f"표 첫 행으로는 {_kind_names(guessed)} 표로 보이나 {done} "
                           f"(페이지 종류: {page_category or '없음'}) - 첫 행: {head}",
                           page, table_index, internal_id)
        elif kind and row_count == 0:
            # 키워드로도 그 종류로 보이는 표가 0건이면 확인, 페이지 종류만으로 성과 표로 본 것은 참고
            severity = SEV_CHECK if kind in guessed else SEV_INFO
            self.add_issue(severity, 'TABLE_EMPTY',
                           f"{KIND_NAMES[kind]} 표로 읽었지만 0건 (값이 비었거나 표 모양이 예상과 다름) - 첫 행: {head}",
                           page, table_index, internal_id)

    def page_unclassified(self, internal_id: int, page: int, page_category: Optional[str], table_count: int) -> None:
        """페이지 종류가 없어(overview/performance/plan 아님) 표를 읽지 않은 페이지"""
        if table_count:
            self.add_issue(SEV_CHECK, 'PAGE_UNCLASSIFIED',
                           f"페이지 종류({page_category or '없음'})를 몰라 표 {table_count}개를 읽지 않음",
                           page, None, internal_id)

    def page_error(self, internal_id: Optional[int], page: int, message: str) -> None:
        self.add_issue(SEV_ERROR, 'PAGE_ERROR', f"처리 중 오류로 이 페이지를 건너뜀: {message}",
                       page, None, internal_id)

    def no_year(self, year) -> None:
        """문서 연도를 알 수 없음 (문서당 1건)"""
        if self.document in self._no_year_documents:
            return
        self._no_year_documents.add(self.document)
        self.add_issue(SEV_ERROR, 'NO_YEAR',
                       f"문서 연도를 알 수 없음({year}) - 파일명에 20XX 연도를 넣거나 JSON metadata.document_year 확인. "
                       f"실적 연도가 {year - 1 if isinstance(year, int) else '?'}로 기록됨")

    # ------------------------------------------------------------------
    # 리포트
    # ------------------------------------------------------------------
    def _project_issues(self, plan_data: List[Dict], matching_enabled: bool) -> List[Issue]:
        """사업 단위 점검 (문서 끝까지 본 뒤에 판단해야 하는 것들)"""
        issues = []
        for record in plan_data:
            internal_id = record.get('_internal_id')
            info = self._projects.get(internal_id) or {'document': self.document, 'rows': Counter(),
                                                       'overview': False}
            doc = info['document']
            rows = info['rows']
            for kind, code in (('budget', 'NO_BUDGET'), ('schedule', 'NO_SCHEDULE'),
                               ('performance', 'NO_PERFORMANCE')):
                if not rows.get(kind):
                    issues.append(Issue(SEV_CHECK, code, doc, f"{KIND_NAMES[kind]} 행이 0건",
                                        internal_id=internal_id))
            if not info['overview']:
                issues.append(Issue(SEV_CHECK, 'NO_OVERVIEW', doc, "개요(overview) 페이지를 한 번도 거치지 않음 "
                                    "- 부처·기관·목표 등이 비어 있을 수 있음", internal_id=internal_id))
            status = record.get('_match_status', STATUS_UNMATCHED)
            if status == STATUS_TENTATIVE:
                issues.append(Issue(SEV_CHECK, 'MATCH_TENTATIVE', doc,
                                    f"추정 매칭 {record.get('_match_reason')}({record.get('_match_score')}점) → "
                                    f"DB '{record.get('_db_biz', '')}' / '{record.get('_db_detail', '')}' "
                                    f"- 맞으면 대응표에 추가", internal_id=internal_id))
            elif status == STATUS_UNMATCHED and matching_enabled:
                # DB 목록 없이(--skip-db) 돌리면 모든 사업이 미매칭이라 잡음이 되므로 매칭을 시도했을 때만
                issues.append(Issue(SEV_INFO, 'MATCH_NONE', doc, "DB에서 사업을 찾지 못함 (TEMP_ ID, 적재 제외)",
                                    internal_id=internal_id))

        for plan_id, records in duplicate_plan_id_groups(plan_data).items():
            names = ', '.join(f"'{r.get('BIZ_NM')}'" for r in records)
            for record in records:
                info = self._projects.get(record.get('_internal_id')) or {'document': self.document}
                issues.append(Issue(SEV_CHECK, 'DUPLICATE_PLAN_ID', info['document'],
                                    f"같은 PLAN_ID가 사업 {len(records)}건에 배정됨: {names}",
                                    internal_id=record.get('_internal_id')))

        for doc, pages in self._pages_before_project.items():
            issues.append(Issue(SEV_INFO, 'PAGES_BEFORE_FIRST_PROJECT', doc,
                                f"첫 사업이 나오기 전이라 건너뛴 페이지 {len(pages)}개: {compress_pages(pages)}",
                                page=min(pages)))
        return issues

    def _pages_text(self, info: Dict) -> str:
        own = info['pages'].get(info['document'], set())
        parts = [compress_pages(own)] if own else []
        parts += [f"{doc}: {compress_pages(pages)}" for doc, pages in info['pages'].items()
                  if doc != info['document']]
        return ' / '.join(parts)

    def build(self, plan_data: List[Dict], matching_enabled: bool = True) -> Tuple[List[Dict], List[Dict]]:
        """(quality_summary 행, quality_issues 행)"""
        by_id = {r.get('_internal_id'): r for r in plan_data}
        issues = self._issues + self._project_issues(plan_data, matching_enabled)

        per_project = Counter(i.internal_id for i in issues if i.internal_id is not None)

        def first_page(internal_id):
            info = self._projects.get(internal_id)
            pages = info['pages'].get(info['document']) if info else None
            return min(pages) if pages else 0

        def sort_key(i: Issue):
            page = i.page if i.page is not None else first_page(i.internal_id)
            return (_SEV_RANK[i.severity], i.document, page, -1 if i.table_index is None else i.table_index,
                    by_id.get(i.internal_id, {}).get('NUM', 0), i.code)

        issue_rows = []
        for i in sorted(issues, key=sort_key):
            record = by_id.get(i.internal_id, {})
            issue_rows.append({
                'SEVERITY': i.severity, 'CODE': i.code, 'DOCUMENT': i.document,
                'PAGE': '' if i.page is None else i.page,
                'TABLE_INDEX': '' if i.table_index is None else i.table_index,
                'PLAN_ID': record.get('PLAN_ID', ''), 'BIZ_NM': record.get('BIZ_NM', ''),
                'MESSAGE': i.message,
            })

        summary_rows = []
        for record in plan_data:
            internal_id = record.get('_internal_id')
            info = self._projects.get(internal_id) or {'document': self.document, 'pages': {}, 'rows': Counter()}
            rows = info['rows']
            summary_rows.append({
                'NUM': record.get('NUM'), 'YEAR': record.get('YEAR'), 'PLAN_ID': record.get('PLAN_ID'),
                'MATCH_STATUS': record.get('_match_status', STATUS_UNMATCHED),
                'BIZ_NM': record.get('BIZ_NM'), 'DETAIL_BIZ_NM': record.get('DETAIL_BIZ_NM'),
                'DOCUMENT': info['document'], 'PAGES': self._pages_text(info),
                # 사업이 직접 만든 행 수 - 같은 PLAN_ID를 여러 사업이 공유하면 최종 CSV의 PLAN_ID별 건수와 다를 수 있음
                'BUDGET_ROWS': rows.get('budget', 0), 'SCHEDULE_ROWS': rows.get('schedule', 0),
                'PERFORMANCE_ROWS': rows.get('performance', 0), 'ACHIEVEMENT_ROWS': rows.get('achievement', 0),
                'ISSUES': per_project.get(internal_id, 0),
            })
        return summary_rows, issue_rows

    def write(self, output_dir, plan_data: List[Dict], matching_enabled: bool = True) -> Tuple[Path, Path]:
        """quality_summary.csv / quality_issues.csv 저장 + 로그 요약"""
        summary_rows, issue_rows = self.build(plan_data, matching_enabled)
        self.last_issue_rows = issue_rows
        output_dir = Path(output_dir)
        paths = []
        for name, columns, rows in ((SUMMARY_FILE, SUMMARY_COLUMNS, summary_rows),
                                    (ISSUES_FILE, ISSUE_COLUMNS, issue_rows)):
            path = output_dir / name
            with open(path, 'w', newline='', encoding='utf-8-sig') as f:
                writer = csv.DictWriter(f, fieldnames=columns, extrasaction='ignore')
                writer.writeheader()
                writer.writerows(rows)
            paths.append(path)

        severity = self.severity_counts()
        codes = Counter(r['CODE'] for r in issue_rows)
        logger.info(f"🩺 점검 리포트: 오류 {severity[SEV_ERROR]}건 / 확인 {severity[SEV_CHECK]}건 / "
                    f"참고 {severity[SEV_INFO]}건")
        if codes:
            logger.info("   코드별: " + ', '.join(f"{code} {n}" for code, n in sorted(codes.items())))
        logger.info(f"   → {paths[1]} (사업별 요약: {paths[0].name})")
        return paths[0], paths[1]

    def severity_counts(self) -> Counter:
        """마지막으로 쓴 리포트의 심각도별 건수"""
        counts = Counter({SEV_ERROR: 0, SEV_CHECK: 0, SEV_INFO: 0})
        counts.update(r['SEVERITY'] for r in self.last_issue_rows)
        return counts
