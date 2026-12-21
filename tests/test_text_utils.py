"""텍스트 정리 함수(normalization.text_utils) 테스트"""
from normalization.text_utils import clean_text, extract_bracket_text, normalize_for_matching, table_header_text
from normalize_government_standard import GovernmentStandardNormalizer


def test_clean_text_removes_brackets_and_collapses_spaces():
    assert clean_text('  바이오·의료(R&D)  「신약」 "개발"\n\t연구 ') == '바이오의료R&D 신약 개발 연구'


def test_clean_text_max_length_and_empty():
    assert clean_text('가나다라마바', 3) == '가나다'
    assert clean_text(None) == ''
    assert clean_text('') == ''


def test_normalize_for_matching_removes_spaces_and_symbols():
    assert normalize_for_matching('바이오 의료(R&D)/정밀-의학 『사업』') == '바이오의료R&D정밀의학사업'
    assert normalize_for_matching("A'B\"C`D") == 'ABCD'
    assert normalize_for_matching(None) == ''
    # 띄어쓰기·가운뎃점 차이는 같은 키
    assert normalize_for_matching('바이오 의료') == normalize_for_matching('바이오·의료') == '바이오의료'


def test_extract_bracket_text_first_match():
    assert extract_bracket_text('머리 『 보건복지부 』 본문 『과기부』') == '보건복지부'
    assert extract_bracket_text('괄호 없음') is None


def test_table_header_text_lowercases_first_row():
    assert table_header_text([['사업비', 'A', None, 3], ['무시']]) == '사업비 a none 3'


def test_class_keeps_legacy_static_names():
    assert GovernmentStandardNormalizer._clean_text('(가)') == '가'
    assert GovernmentStandardNormalizer._normalize_for_matching('가 나') == '가나'
