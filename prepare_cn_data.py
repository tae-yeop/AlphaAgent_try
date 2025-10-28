"""
중국 주식 데이터 다운로드 스크립트
목적: Baostock API를 사용하여 중국 A주 시장 데이터를 CSV 형식으로 다운로드
특징: 
  - 증분 업데이트 지원 (기존 데이터에 새 데이터만 추가)
  - 후복권(back-adjusted) 가격 사용 (배당/분할 반영)
  - 생존 편향 제거 (상장폐지 종목 포함)
"""

import baostock as bs  # 중국 증권 데이터 제공 라이브러리
import pandas as pd
from datetime import datetime, timedelta
import time
from tqdm import tqdm  # 진행률 표시
from pathlib import Path
from dateutil.relativedelta import relativedelta
import numpy as np

def get_all_stocks_in_period(start_date, end_date):
    """
    지정 기간 동안 존재했던 모든 주식 코드를 수집
    
    Args:
        start_date (str): 시작일 (예: '2015-01-01')
        end_date (str): 종료일 (예: '2025-10-17')
    
    Returns:
        set: 주식 코드 집합 (예: {'sh.600000', 'sz.000001', ...})
    
    중요: 생존 편향(Survivorship Bias) 제거
    - 현재 거래 중인 종목만 사용하면 과거 수익률이 과대평가됨
    - 상장폐지/파산 종목도 포함해야 현실적인 백테스트 가능
    """
    all_stocks = set()  # 중복 제거를 위한 set 사용
    start = datetime.strptime(start_date, '%Y-%m-%d')
    end = datetime.strptime(end_date, '%Y-%m-%d')
    current = start
    
    # 매년 한 번씩 해당 시점의 모든 상장 종목 조회
    while current <= end:
        query_date = current.strftime('%Y-%m-%d')
        
        # Baostock API: 특정 날짜에 상장된 모든 종목 조회
        stock_rs = bs.query_all_stock(query_date)
        stock_df = stock_rs.get_data()
        
        if not stock_df.empty:
            # 종목 코드를 set에 추가 (중복 자동 제거)
            all_stocks.update(stock_df['code'].tolist())
        
        # 1년씩 증가 (매년 조회하여 신규 상장/폐지 종목 포착)
        current += relativedelta(years=1)
        if current > end:
            break
    
    print(f"공통获取到 {len(all_stocks)} 只股票")
    print(f"📊 총 {len(all_stocks)}개 종목 발견 (상장폐지 포함)")
    return all_stocks


def download_stock_data(start_date, end_date, output_dir):
    """
    주식 데이터를 다운로드하거나 기존 데이터를 업데이트
    
    Args:
        start_date (str): 전체 데이터 시작일
        end_date (str): 데이터 종료일 (보통 오늘)
        output_dir (str): CSV 파일 저장 경로
    
    동작 방식:
        1. 모든 종목 코드 수집
        2. 각 종목별로 CSV 파일 확인
        3. 기존 파일 있으면 마지막 날짜 이후만 다운로드 (증분 업데이트)
        4. 없으면 전체 기간 다운로드
    """
    output_path = Path(output_dir).expanduser()  # ~ 경로 확장
    output_path.mkdir(parents=True, exist_ok=True)  # 디렉토리 생성
    
    # Baostock 로그인 (API 사용을 위한 인증)
    lg = bs.login()
    if lg.error_code != '0':
        print(f'❌ Baostock 로그인 실패: {lg.error_msg}')
        return
    
    try:
        # Step 1: 모든 종목 코드 수집
        all_stocks = get_all_stocks_in_period(start_date, end_date)
        
        # 다운로드할 데이터 필드 정의
        fields = "date,code,open,high,low,close,preclose,volume,amount,turn,tradestatus,pctChg,peTTM,pbMRQ,psTTM,pcfNcfTTM,isST"
        # date: 날짜
        # code: 종목코드
        # open/high/low/close: 시/고/저/종가
        # preclose: 전일종가
        # volume: 거래량
        # amount: 거래대금
        # turn: 회전율
        # pctChg: 등락률
        # peTTM: PER (Trailing 12 months)
        # pbMRQ: PBR
        # isST: ST종목 여부 (특별처리, 퇴출 위험)
        
        from concurrent.futures import ThreadPoolExecutor, as_completed
        
        def download_single_stock(code):
            """
            단일 종목 데이터 다운로드 및 업데이트
            
            핵심 로직: 증분 업데이트 (Incremental Update)
            - 매번 전체 데이터 다운로드하면 시간 낭비
            - 기존 CSV의 마지막 날짜 이후만 다운로드
            """
            # 파일명에서 점(.) 제거 (sh.600000 → sh600000)
            code_clean = code.replace('.', '')
            output_file = output_path / f"{code_clean}.csv"
            
            # ===== 증분 업데이트 로직 시작 =====
            if output_file.exists():
                # 기존 CSV 파일이 있는 경우
                existing_df = pd.read_csv(output_file)
                
                if not existing_df.empty:
                    # 마지막 날짜 확인
                    existing_df['date'] = pd.to_datetime(existing_df['date'])
                    last_date = existing_df['date'].max()
                    
                    # 다음 날부터 다운로드
                    code_download_start_date = (last_date + timedelta(days=1)).strftime('%Y-%m-%d')
                    
                    # 이미 최신이면 스킵
                    if code_download_start_date == end_date:
                        print(f"✅ {code} 이미 최신 상태 (업데이트 불필요)")
                        return
                else:
                    # 파일은 있지만 비어있으면 전체 다운로드
                    code_download_start_date = start_date
            else:
                # 파일 없으면 전체 다운로드
                code_download_start_date = start_date
            
            # ===== 데이터 다운로드 =====
            print(f"📥 {code} 다운로드 중... ({code_download_start_date} ~ {end_date})")
            
            # Baostock API: 일별(K선) 데이터 조회
            rs = bs.query_history_k_data_plus(
                code,
                fields,
                start_date=code_download_start_date,
                end_date=end_date,
                frequency="d",  # 일별 데이터 (d=day, w=week, m=month)
                adjustflag="1"  # 후복권 (1=후복권, 2=전복권, 3=무복권)
                # 후복권: 과거 가격을 현재 기준으로 조정 (배당/분할 반영)
                # 예: 2:1 분할 → 과거 100원을 50원으로 조정
            )
            
            if rs.error_code != '0':
                print(f"❌ {code} 데이터 다운로드 실패: {rs.error_msg}")
                return
            
            # 결과를 리스트로 변환
            data_list = []
            while rs.next():
                data_list.append(rs.get_row_data())

            # ===== 복권 팩터(Adjustment Factor) 다운로드 =====
            # 복권 팩터: 배당/분할로 인한 가격 조정 계수
            # 예: 배당 후 factor=1.05 → 과거 가격 × 1.05
            rs_list = []
            rs_adj = bs.query_adjust_factor(
                code,
                start_date=code_download_start_date,
                end_date=end_date,
            )

            while (rs_adj.error_code == '0') & rs_adj.next():
                rs_list.append(rs_adj.get_row_data())

            # 복권 팩터 DataFrame 생성
            adj_df = pd.DataFrame(rs_list, columns=rs_adj.fields).set_index('dividOperateDate')['adjustFactor']
            adj_df = adj_df.rename('factor')

            
            if data_list:
                # ===== DataFrame 생성 및 전처리 =====
                new_df = pd.DataFrame(data_list, columns=rs.fields).set_index('date')
                
                # 가격 데이터와 복권 팩터 결합
                new_df = pd.concat([new_df, adj_df], axis=1)
                
                # NaN 처리: 앞의 값으로 채우기 (forward fill), 없으면 1로
                new_df = new_df.ffill().fillna(1)
                
                # 종목 코드 정리 (sh.600000 → sh600000)
                new_df['code'] = new_df['code'].str.replace('.', '', regex=False)
                
                # 숫자형 컬럼 변환 (문자열 → float)
                numeric_cols = new_df.columns[2:]
                new_df[numeric_cols] = new_df[numeric_cols].apply(pd.to_numeric, errors='coerce')

                # 인덱스를 컬럼으로 변환
                new_df = new_df.reset_index()
                new_df = new_df.rename(columns={'index': 'date'})
                
                # ===== 기존 데이터와 병합 =====
                if output_file.exists():
                    # 기존 데이터 + 새 데이터 결합
                    combined_df = pd.concat([existing_df, new_df], ignore_index=True)
                    
                    # 중복 제거 (같은 날짜/종목 중복 방지)
                    combined_df = combined_df.drop_duplicates(subset=['date', 'code'])
                    
                    # 날짜 기준 정렬
                    combined_df['date'] = pd.to_datetime(combined_df['date'])
                    combined_df = combined_df.sort_values('date')
                else:
                    combined_df = new_df
                
                # ===== CSV 파일 저장 =====
                combined_df.to_csv(output_file, index=False, encoding='utf-8')
                print(f"💾 {code} 저장 완료 ({len(combined_df)}행)")
        
        # ===== 병렬 다운로드 실행 =====
        # ThreadPoolExecutor: 여러 종목을 동시에 다운로드 (속도 향상)
        # max_workers=1: 동시 작업 수 (Baostock API 부하 방지)
        with ThreadPoolExecutor(max_workers=1) as executor:
            # 모든 종목에 대해 다운로드 작업 제출
            futures = [executor.submit(download_single_stock, code) for code in all_stocks]
            
            # tqdm: 진행률 표시 (5000개 종목 중 현재 몇 개 완료)
            for _ in tqdm(as_completed(futures), total=len(futures), desc="📊 다운로드 진행률"):
                pass
                
    finally:
        # Baostock 로그아웃 (리소스 정리)
        bs.logout()



def download_oneday_stock_data_(date):
    """
    특정 날짜의 모든 상장 종목 정보 조회 (테스트용 함수)
    
    Args:
        date (str): 조회 날짜 (예: '2025-10-17')
    
    용도: 
        - 특정 시점에 어떤 종목들이 상장되어 있었는지 확인
        - 종목 유니버스 생성 시 참고용
    """

    #### Baostock 로그인 ####
    lg = bs.login()
    print('🔐 로그인 결과 코드:', lg.error_code)
    print('🔐 로그인 메시지:', lg.error_msg)

    #### 특정 날짜의 모든 상장 종목 조회 ####
    rs = bs.query_all_stock(day=date)
    print('📊 종목 조회 결과 코드:', rs.error_code)
    print('📊 종목 조회 메시지:', rs.error_msg)

    #### 결과를 DataFrame으로 변환 ####
    data_list = []
    while (rs.error_code == '0') & rs.next():
        # 한 줄씩 읽어서 리스트에 추가
        data_list.append(rs.get_row_data())
    
    result = pd.DataFrame(data_list, columns=rs.fields)
    
    # 결과 출력
    # 컬럼: code (종목코드), code_name (종목명), type (유형), etc.
    print(result)

    #### Baostock 로그아웃 ####
    bs.logout()


# ===== 메인 실행 부분 =====
if __name__ == '__main__':
    """
    스크립트 직접 실행 시 동작
    
    실행 방법:
        python prepare_cn_data.py
    
    결과:
        ~/.qlib/qlib_data/cn_data/raw_data_back_adjust/ 에
        sh600000.csv, sh600001.csv, ... 약 5,000개 CSV 파일 생성
    """
    
    # ===== 설정 =====
    START_DATE = '2014-12-31'  # 데이터 시작일 (약 10년치)
    END_DATE = (datetime.now()).strftime('%Y-%m-%d')  # 오늘까지
    DATA_DIR = '~/.qlib/qlib_data/cn_data/raw_data_back_adjust'  # 저장 경로
    
    # raw_data_back_adjust: 후복권 데이터 저장 폴더
    # ~ 는 홈 디렉토리 (Linux: /home/사용자명/)
    
    print("=" * 60)
    print("🚀 중국 A주 데이터 다운로드 시작")
    print(f"📅 기간: {START_DATE} ~ {END_DATE}")
    print(f"💾 저장 경로: {DATA_DIR}")
    print("=" * 60)
    
    # ===== 다운로드 실행 =====
    download_stock_data(START_DATE, END_DATE, DATA_DIR)
    
    # ===== 완료 메시지 =====
    print("=" * 60)
    print("✅ 다운로드 완료!")
    print(f"📂 CSV 파일 위치: {Path(DATA_DIR).expanduser()}")
    print("📌 다음 단계: dump_bin.py로 Qlib Binary 변환")
    print("=" * 60)
    
    # 테스트용 함수 (필요시 주석 해제)
    # download_oneday_stock_data_((datetime.now()-timedelta(days=1)).strftime('%Y-%m-%d'))