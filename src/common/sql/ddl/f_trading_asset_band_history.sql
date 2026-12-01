CREATE TABLE IF NOT EXISTS `f_trading_asset_band_history` (
  `id` bigint NOT NULL AUTO_INCREMENT COMMENT '행 식별용 자동 증가 번호',
  `asset_type` varchar(20) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '자산 유형',
  `asset_code` varchar(20) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '종목 코드',
  `band_q1` decimal(16,2) NOT NULL COMMENT '밴드 API 응답 Q1',
  `band_q2` decimal(16,2) NOT NULL COMMENT '밴드 API 응답 Q2',
  `band_q3` decimal(16,2) NOT NULL COMMENT '밴드 API 응답 Q3',
  `start_market_time` datetime NOT NULL COMMENT '밴드 API에 보낸 시세 구간 시작 시각',
  `end_market_time` datetime NOT NULL COMMENT '밴드 API에 보낸 시세 구간 종료 시각',
  `execution_state` varchar(20) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '호출 당시 실행 상태',
  `created_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '데이터 수집 일시',
  PRIMARY KEY (`id`),
  KEY `idx_asset_created` (`asset_type`,`asset_code`,`created_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='밴드 API 호출 이력 (Insert, append-only)';
