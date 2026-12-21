"""사업 개요 페이지 → TB_PLAN_DATA 기본정보 (순수 함수)

- 사업명(extract_project_names): 2열 표의 '세부사업명'→BIZ_NM, '내역사업명'→DETAIL_BIZ_NM,
  없으면 본문 "세부사업명 xxx" 줄에서. 새 사업 레코드의 빈 틀은 new_plan_record
- 개요 필드(build_overview_updates): 2열 표(키|값)와 본문 패턴을 합쳐 TB_PLAN_DATA에 덮어쓸 값을 만듦
  부처명: 표('부처명' 등) → 본문 『부처명』 → 주관기관 문자열의 '~부'. 못 찾으면 None(호출 측이 '미분류')
  사업목표/사업내용: '○ 사업목표' ~ '○ 사업내용', '○ 사업내용' ~ '(2)/②/③' 구간
  주관/관리기관: '○ 주관기관 : xxx' 줄 우선, 없으면 표 / 대표분야·비중: '비중 생명과학(100), Red(10)...'
- 문자열 값은 clean_text로 특수문자를 지우고 768자(목표·내용은 4000자)로 자름
"""
import re
from typing import Any, Dict, List, Optional, Tuple

from .text_utils import clean_text, extract_bracket_text


# ----------------------------------------------------------------------
# 사업명 / 새 사업 레코드
# ----------------------------------------------------------------------
def extract_project_names(text: str, tables: List[Dict]) -> Tuple[Optional[str], Optional[str]]:
    """페이지 표·본문에서 (세부사업명 → BIZ_NM, 내역사업명 → DETAIL_BIZ_NM) 추출 (없으면 None)"""
    biz_name = None         # 세부사업명 → BIZ_NM (DB 구조에 맞게)
    detail_biz_name = None  # 내역사업명 → DETAIL_BIZ_NM (DB 구조에 맞게)

    # 테이블에서 찾기
    for table in tables:
        rows = table.get('data', [])
        for row in rows:
            if len(row) < 2:
                continue

            key = str(row[0]).strip()
            value = str(row[1]).strip()

            if '세부사업명' in key and value:
                biz_name = value         # 세부사업명 → BIZ_NM
            elif '내역사업명' in key and value:
                detail_biz_name = value  # 내역사업명 → DETAIL_BIZ_NM
            elif '사업명' in key and value and '세부' not in key and '내역' not in key:
                # "사업명"만 있으면 BIZ_NM으로 사용 (세부사업명이 없을 때 대체)
                if not biz_name:
                    biz_name = value

    # 텍스트에서 찾기 (테이블에서 못 찾았을 경우)
    if not biz_name:
        match = re.search(r'세부사업명\s+([^\n]+)', text)
        if match:
            biz_name = match.group(1).strip()

    if not detail_biz_name:
        match = re.search(r'내역사업명\s+([^\n]+)', text)
        if match:
            detail_biz_name = match.group(1).strip()

    return biz_name, detail_biz_name


def new_plan_record(sub_id: int, plan_id: str, year: int, biz_name: str, detail_biz_name: str,
                    nation_organ: Optional[str]) -> Dict[str, Any]:
    """TB_PLAN_DATA 레코드 생성 (키 순서 = CSV 컬럼 순서, '_' 키는 내부용)"""
    return {
        '_internal_id': sub_id,
        'PLAN_ID': plan_id,
        'YEAR': year,
        'NUM': sub_id,
        'NATION_ORGAN_NM': clean_text(nation_organ, 768) if nation_organ else "미분류",
        'BIZ_NM': biz_name if biz_name else '',  # 내역사업명 → BIZ_NM
        'DETAIL_BIZ_NM': detail_biz_name if detail_biz_name else '',  # 세부사업명 → DETAIL_BIZ_NM
        'BIZ_TYPE': None,
        'AREA': None,
        'REP_FLD': None,
        'BIOLOGY_WEI': None,  # 가중치는 NULL (나중에 수동 입력)
        'RED_WEI': None,
        'GREEN_WEI': None,
        'WHITE_WEI': None,
        'FUSION_WEI': None,
        'LEAD_ORGAN_NM': None,
        'MNG_ORGAN_NM': None,
        'BIZ_SDT': None,
        'BIZ_EDT': None,
        'RESPERIOD': None,
        'CUR_RESPERIOD': None,
        'TOTAL_RESPRC': None,  # 나중에 예산 테이블에서 집계
        'TOTAL_RESPRC_GOV': None,
        'TOTAL_RESPRC_CIV': None,
        'CUR_RESPRC': None,
        'CUR_RESPRC_GOV': None,
        'CUR_RESPRC_CIV': None,
        'LAST_GOAL': None,
        'BIZ_CONTENTS': None,
        'BIZ_CONTENTS_KEYWORD': None,
        'REGUL_WEI': None,
        'WEI': None,
        'PERFORM_PRC': None,
        'PLAN_PRC': None,
        # 내부용 (CSV/DB에 저장하지 않음): JSON에서 읽은 원본 사업명 - 재등장 시 중복 생성 방지
        '_src_biz': biz_name,
        '_src_detail': detail_biz_name,
    }


# ----------------------------------------------------------------------
# 개요 페이지
# ----------------------------------------------------------------------
def collect_table_fields(tables: List[Dict]) -> Dict[str, str]:
    """2열 이상인 표 행에서 {첫 칸: 둘째 칸} 수집 (뒤에 나온 같은 키가 덮어씀)"""
    overview_data = {}
    for table in tables:
        rows = table.get('data', [])
        for row in rows:
            if len(row) >= 2:
                key = str(row[0]).strip()
                value = str(row[1]).strip()
                if key and value:
                    overview_data[key] = value
    return overview_data


def get_value_with_alternatives(data: dict, *keys):
    """여러 키워드를 시도하여 값 찾기"""
    for key in keys:
        if key in data and data[key]:
            return data[key]
    return None


def _search_first(patterns: List[str], full_text: str, flags: int, min_length: int, default=None):
    """패턴을 차례로 시도. 매칭값이 min_length 초과면 바로 채택,
    짧으면 다음 패턴을 시도하되 그 값은 일단 유지 (뒤에서 매칭되면 덮어씀). 아무것도 안 맞으면 default"""
    value = default
    for pattern in patterns:
        match = re.search(pattern, full_text, flags)
        if match:
            value = match.group(1).strip()
            if len(value) > min_length:
                break
    return value


def extract_text_fields(full_text: str) -> Dict[str, Any]:
    """개요 페이지 본문에서 사업목표·사업내용·주관/관리기관·대표분야·비중 추출"""
    # 사업목표 추출 (여러 패턴 시도)
    objective = _search_first([
        r'○\s*사업목표\s*(.*?)(?:○\s*사업내용|○\s*추진내용|\(2\)|②|$)',
        r'사업\s*목표\s*[:\s]*(.*?)(?:사업\s*내용|추진\s*내용|\(2\)|②|$)',
        r'최종\s*목표\s*[:\s]*(.*?)(?:사업\s*내용|추진\s*내용|\(2\)|②|$)',
    ], full_text, re.DOTALL | re.IGNORECASE, 10, default="")

    # 사업내용 추출 (여러 패턴 시도)
    content = _search_first([
        r'○\s*사업내용\s*(.*?)(?:\(2\)|②|③|$)',
        r'사업\s*내용\s*[:\s]*(.*?)(?:\(2\)|②|③|$)',
        r'추진\s*내용\s*[:\s]*(.*?)(?:\(2\)|②|③|$)',
    ], full_text, re.DOTALL | re.IGNORECASE, 10, default="")

    # ✨ 신규: 텍스트 본문에서 주관기관, 관리기관 추출 (PDF 구조 반영)
    # 주관기관 패턴 (예: "○ 주관기관 : 과학기술정보통신부")
    lead_organ_text = _search_first([
        r'○\s*주관기관\s*[:：]\s*([^\n○]+)',
        r'주관\s*기관\s*[:：]\s*([^\n○]+)',
        r'○\s*추진기관\s*[:：]\s*([^\n○]+)',
    ], full_text, re.IGNORECASE, 2)

    # 관리기관 패턴 (예: "○ 관리기관 : 한국연구재단")
    mng_organ_text = _search_first([
        r'○\s*관리기관\s*[:：]\s*([^\n○]+)',
        r'관리\s*기관\s*[:：]\s*([^\n○]+)',
        r'○\s*전담기관\s*[:：]\s*([^\n○]+)',
    ], full_text, re.IGNORECASE, 2)

    # ✨ 신규: 대표분야 및 비중 텍스트 파싱 (예: "대표분야 생명과학 비중 생명과학(100), Red(10), Green(10), White(10)")
    rep_fld_text = None
    weights = {'BIOLOGY_WEI': None, 'RED_WEI': None, 'GREEN_WEI': None, 'WHITE_WEI': None}

    # 대표분야 패턴
    rep_fld_patterns = [
        r'대표분야\s*[:：]?\s*([가-힣]+)',
        r'대표\s*분야\s*[:：]?\s*([가-힣]+)',
    ]
    for pattern in rep_fld_patterns:
        match = re.search(pattern, full_text, re.IGNORECASE)
        if match:
            rep_fld_text = match.group(1).strip()
            break

    # 비중 패턴 (예: "생명과학(100), Red(10), Green(10), White(10)")
    weight_pattern = r'비중\s*[:：]?\s*([^\n○]+)'
    weight_match = re.search(weight_pattern, full_text, re.IGNORECASE)
    if weight_match:
        weight_text = weight_match.group(1).strip()

        # 개별 가중치 추출 (생명과학(100), Red(10) 형식)
        biology_match = re.search(r'생명과학\s*\((\d+)\)', weight_text)
        if biology_match:
            weights['BIOLOGY_WEI'] = int(biology_match.group(1))

        for column, label in (('RED_WEI', 'Red'), ('GREEN_WEI', 'Green'), ('WHITE_WEI', 'White')):
            color_match = re.search(label + r'\s*\((\d+)\)', weight_text, re.IGNORECASE)
            if color_match:
                weights[column] = int(color_match.group(1))

    return {
        'objective': objective,
        'content': content,
        'lead_organ': lead_organ_text,
        'mng_organ': mng_organ_text,
        'rep_fld': rep_fld_text,
        'weights': weights,
    }


def find_nation_organ(table_fields: Dict[str, str], full_text: str, lead_organ_text: Optional[str]) -> Optional[str]:
    """부처명 (NATION_ORGAN_NM) - 표 → 본문 『』 → 주관기관의 '~부' 순으로 찾고, 없으면 None"""
    nation_organ = get_value_with_alternatives(
        table_fields,
        '부처명', '소관부처', '소관', '부처',
        '주무부처', '담당부처'
    )
    if not nation_organ:
        # 본문에서 『부처명』 패턴 추출
        nation_organ = extract_bracket_text(full_text)

    if not nation_organ and lead_organ_text:
        # 주관기관에서 "~부" 형태 추출
        lead_organ_str = str(lead_organ_text) if lead_organ_text else ""
        ministry_match = re.search(r'([가-힣]+부)(?:관리기관|전담기관|주관|[\s:]|$)', lead_organ_str)
        if ministry_match:
            nation_organ = ministry_match.group(1).strip()

    return nation_organ


def build_overview_updates(table_fields: Dict[str, str], text_fields: Dict[str, Any],
                           full_text: str) -> Dict[str, Any]:
    """
    TB_PLAN_DATA 레코드에 덮어쓸 {컬럼: 값} 생성

    DETAIL_BIZ_NM/BIZ_NM/가중치는 값을 찾았을 때만 포함되고, 나머지는 항상 포함(못 찾으면 None).
    NATION_ORGAN_NM 이 None 이면 부처명 미추출 (호출 측이 경고 후 '미분류'로 채움)
    """
    updates: Dict[str, Any] = {}

    #  부처명 (NATION_ORGAN_NM) - 필수 필드!
    nation_organ = find_nation_organ(table_fields, full_text, text_fields['lead_organ'])
    updates['NATION_ORGAN_NM'] = clean_text(nation_organ, 768) if nation_organ else None

    #  DETAIL_BIZ_NM: 세부사업명 (overview 테이블의 "세부사업명")
    detail_biz_nm = get_value_with_alternatives(table_fields, '세부사업명', '사업명', '사업이름')
    if detail_biz_nm:
        updates['DETAIL_BIZ_NM'] = clean_text(detail_biz_nm, 768)

    #  BIZ_NM: 내역사업명 (overview 테이블의 "내역사업명")
    biz_nm = get_value_with_alternatives(table_fields, '내역사업명')
    if biz_nm:
        updates['BIZ_NM'] = clean_text(biz_nm, 768)

    biz_type = get_value_with_alternatives(table_fields, '사업성격', '사업유형', '유형')
    updates['BIZ_TYPE'] = clean_text(biz_type, 768) if biz_type else None

    rep_fld = text_fields['rep_fld'] if text_fields['rep_fld'] else get_value_with_alternatives(
        table_fields, '대표분야', '분야', '대표 분야')
    updates['REP_FLD'] = clean_text(rep_fld, 768) if rep_fld else None

    # 가중치 (텍스트에서 추출한 값 저장)
    for column, value in text_fields['weights'].items():
        if value is not None:
            updates[column] = value

    # 3대 영역
    area = get_value_with_alternatives(table_fields, '3대영역', '3대 영역', '영역')
    updates['AREA'] = area[:768] if area else None

    # 주관기관 (텍스트 추출 우선, 없으면 테이블에서)
    lead_organ = text_fields['lead_organ'] if text_fields['lead_organ'] else get_value_with_alternatives(
        table_fields,
        '주관기관', '주관 기관', '주관기관명',
        '주관', '주관부처', '전담기관'
    )
    updates['LEAD_ORGAN_NM'] = clean_text(lead_organ, 768) if lead_organ else None

    # 관리기관 (텍스트 추출 우선, 없으면 테이블에서)
    mng_organ = text_fields['mng_organ'] if text_fields['mng_organ'] else get_value_with_alternatives(
        table_fields,
        '관리기관', '관리 기관', '관리기관명',
        '총괄기관', '전문기관'
    )
    updates['MNG_ORGAN_NM'] = clean_text(mng_organ, 768) if mng_organ else None

    # 최종목표
    objective = text_fields['objective']
    updates['LAST_GOAL'] = clean_text(objective, 4000) if objective else None

    # 사업내용
    content = text_fields['content']
    updates['BIZ_CONTENTS'] = clean_text(content, 4000) if content else None

    return updates
