CREATE TABLE IF NOT EXISTS `s_trading_account` (
  `account_no` varchar(20) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '계좌번호',
  `asset_type` varchar(20) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '자산 유형 (CASH, STOCK 등)',
  `asset_code` varchar(20) COLLATE utf8mb4_unicode_ci NOT NULL COMMENT '종목 코드',
  `own_quantity` bigint NOT NULL DEFAULT '0' COMMENT '보유수량',
  `trde_able_qty` bigint NOT NULL DEFAULT '0' COMMENT '매매가능수량',
  `own_amount` decimal(16,2) NOT NULL DEFAULT '0.00' COMMENT '종목 평가금액 또는 CASH 행의 주문가능금액',
  `created_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '데이터 수집 일시',
  PRIMARY KEY (`account_no`,`asset_type`,`asset_code`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='계좌 보유/현금 현황 (Overwrite)';
