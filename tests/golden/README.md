# 정답 기준(골든) 테스트

`tests/test_golden.py`가 이 폴더의 케이스(`<케이스>/input.json`이 있는 폴더)를 모두 찾아 정규화한 뒤
`expected/`의 CSV(TB_PLAN_* 5종, matching_review.csv, quality_summary.csv)와 행 단위로 비교합니다.

## 실제 PDF로 정답 만들기

1. 케이스 생성 (현재 코드의 결과로 초안을 만듦)
   `python tools/make_golden.py input/2024년도_xxx.pdf real_2024_p1 --db-csv my_db.csv`
   - 큰 PDF는 확인할 사업 3~5개 분량의 페이지만 잘라 쓰는 것을 권장
   - `--db-csv`: 매칭용 DB 목록(`YEAR,BIZ_NM,DETAIL_BIZ_NM,PLAN_ID`), `--mapping`: 대응표
2. `expected/`의 CSV를 원문 PDF와 한 칸씩 대조해 **틀린 값을 사람이 고침** (이게 정답이 됨)
   - 엑셀로 고칠 때는 "CSV UTF-8"로 저장
3. `python -m pytest tests/test_golden.py`로 지금 코드가 정답과 어디가 다른지 확인
   (다른 곳은 코드를 고칠 대상. 일부러 못 고치는 차이는 README/이슈에 기록)
4. 케이스 폴더(input.json, db_plan_data.csv, expected/)를 커밋
5. 이후 정규화 규칙을 바꾸면 pytest가 자동으로 비교해, 의도하지 않은 변경을 바로 알려 줌
   (의도한 변경이면 expected/를 함께 고쳐 커밋)

`synth_2024_matching`은 합성 PDF 1~11쪽(사업 4개)으로 만든 예시: 확정(완전일치), 추정(DETAIL일치),
같은 PLAN_ID에 추정이 섞여 보류되는 확정(교차일치), 미매칭(+ 일정·예산 페이지 없음)을 담고 있습니다.
