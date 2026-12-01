CREATE TABLE IF NOT EXISTS `f_trading_asset_band` (
  `asset_type` varchar(20) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '자산 유형',
  `asset_code` varchar(20) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '종목 코드',
  `band_q1` decimal(16,2) NOT NULL COMMENT '밴드 API 응답 Q1',
  `band_q2` decimal(16,2) NOT NULL COMMENT '밴드 API 응답 Q2',
  `band_q3` decimal(16,2) NOT NULL COMMENT '밴드 API 응답 Q3',
  `start_market_time` datetime NOT NULL COMMENT '시세 구간 시작 시각',
  `end_market_time` datetime NOT NULL COMMENT '시세 구간 종료 시각',
  `execution_state` varchar(20) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '호출 당시 실행 상태',
  `created_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '데이터 수집 일시',
  PRIMARY KEY (`asset_type`,`asset_code`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='종목별 최신 밴드 API 응답 (Overwrite)';
