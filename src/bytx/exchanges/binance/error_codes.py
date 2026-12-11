"""Binance USDⓈ-M error codes that determine an order's outcome.

Source — the official code table:
https://developers.binance.com/docs/derivatives/usds-margined-futures/error-code
(verified 2026-10-25, fixture ``tests/ground_truth/binance/error_codes.json``).
"""
DOCS = 'https://developers.binance.com/docs/derivatives/usds-margined-futures/error-code'

# -1006 UNEXPECTED_RESP «Execution status unknown»; -1007 TIMEOUT «Send status unknown;
# execution status unknown» — the order may have been accepted
UNKNOWN_OUTCOME = frozenset({'-1006', '-1007'})
# -4116 DUPLICATED_CLIENT_ORDER_ID «clientOrderId is duplicated» — an order with this id already exists
DUPLICATE_CLIENT_ID = frozenset({'-4116'})
# Binance has no separate «no position» code. -2022 REDUCE_ONLY_REJECT «ReduceOnly Order is rejected.» on a
# closing order (reduce-only; in hedge — an order of the positionSide side, reduceOnly is not sent) — the same as Bybit
# 110017: demo 2026-11-04 (hedge) — no side: -2022; a closing order larger than the side is silently trimmed by the
# exchange; the side fully covered by resting closing orders: -2022. Do not retry: check the position and orders.
# Without reduce-only the code stays InvalidOrder.
POSITION_CLOSED: frozenset = frozenset()
POSITION_CLOSED_IF_REDUCE = frozenset({'-2022'})
REDUCE_EXCEEDS: frozenset = frozenset()
UNKNOWN_OUTCOME_UNDOCUMENTED: frozenset = frozenset()
# other exchange errors that ccxt doesn't map to InsufficientFunds. Over WS (ws-fapi) ccxt 4.4.85 parses codes with
# the shared table, without USDⓈ-M — any rejection arrives as a bare ExchangeError (→ «outcome unknown», ArbDesk
# conformance 2026-12-04): -2018 BALANCE_NOT_SUFFICIENT, -2019 MARGIN_NOT_SUFFICIEN, -2028 MIN_LEVERAGE_RATIO
# «insufficient margin balance», -4050 CROSS_BALANCE_INSUFFICIENT, -4051 ISOLATED_BALANCE_INSUFFICIENT
INSUFFICIENT_FUNDS = frozenset({'-2018', '-2019', '-2028', '-4050', '-4051'})
# Account restrictions (USDⓈ-M docs, checked 2026-12-04): -4087 REDUCE_ONLY_ORDER_PERMISSION, -4088
# NO_PLACE_ORDER_PERMISSION, -4109 INACTIVE_ACCOUNT, -4189 ACCOUNT_REDUCE_ONLY, -4192 COOLING_OFF_PERIOD
PERMISSION = frozenset({'-4087', '-4088', '-4109', '-4189', '-4192'})

# Canceling an order no longer in the book: -2011 CANCEL_REJECTED «Cancel request
# failure as open order not found in the orderbook: "Unknown order sent".»; -2013 NO_SUCH_ORDER
# «Order does not exist.» (ccxt 4.4.65 maps -2011 to OperationRejected, not OrderNotFound)
ORDER_NOT_OPEN = frozenset({'-2011', '-2013'})
# Explicit rejection before the engine (spot, https://developers.binance.com/docs/binance-spot-api-docs/errors, checked
# 2026-11-08; the same codes in the USDⓈ-M docs): -1013 INVALID_MESSAGE «The request is rejected by the API. (i.e. The
# request didn't reach the Matching Engine.)» (incl. «Filter failure: …»), -1020 UNSUPPORTED_OPERATION, -1100…-1106
# (characters, count, mandatory, extra/empty parameters), -1108 PARAM_OVERFLOW, -1111 BAD_PRECISION, -1114…-1118
# (timeInForce, orderType, side, empty client id), -1128 OPTIONAL_PARAMS_BAD_COMBO, -1130 INVALID_PARAMETER,
# -1134 BAD_STRATEGY_TYPE. ccxt 4.4.65 gives them BadRequest (→ ExchangeError, reconciliation) — refined to
# InvalidOrder, no reconciliation
# USDⓈ-M placement rejection (docs, checked 2026-12-04; no order exists): -2010 NEW_ORDER_REJECTED, -2020 UNABLE_TO_FILL,
# -2021 ORDER_WOULD_IMMEDIATELY_TRIGGER, -2022 REDUCE_ONLY_REJECT (reduce-only — POSITION_CLOSED_IF_REDUCE first),
# -2023 USER_IN_LIQUIDATION, -2024 POSITION_NOT_SUFFICIENT, -2025 MAX_OPEN_ORDER_EXCEEDED,
# -2026 REDUCE_ONLY_ORDER_TYPE_NOT_SUPPORTED, -2027 MAX_LEVERAGE_RATIO, -4001…-4007 price/amount/stop out of bounds,
# -4013 PRICE_LESS_THAN_MIN_PRICE, -4014 PRICE_NOT_INCREASED_BY_TICK_SIZE, -4015 INVALID_CL_ORD_ID_LEN,
# -4016 / -4024 price beyond the mark price multiplier, -4020 TARGET_STRATEGY_INVALID, -4023 QTY_NOT_INCREASED_BY_STEP_SIZE,
# -4029 / -4030 precision, -4031 INVALID_WORKING_TYPE, -4045 MAX_STOP_ORDER_EXCEEDED, -4060 INVALID_POSITION_SIDE,
# -4061 POSITION_SIDE_NOT_MATCH, -4062 REDUCE_ONLY_CONFLICT, -4105…-4107 symbol under risk control (reduce-only
# only), -4118 REDUCE_ONLY_MARGIN_CHECK_FAILED, -4120 STOP_ORDER_SWITCH_ALGO, -4131 MARKET_ORDER_REJECT,
# -4135 INVALID_ACTIVATION_PRICE, -4137…-4139 closePosition / type, -4140 INVALID_OPENING_POSITION_STATUS,
# -4141 SYMBOL_ALREADY_CLOSED, -4142 STRATEGY_INVALID_TRIGGER_PRICE, -4144 INVALID_PAIR, -4164 MIN_NOTIONAL,
# -4183 / -4184 price beyond the stop price multiplier, -5021 FOK_ORDER_REJECT, -5022 GTX_ORDER_REJECT,
# -5025 LIMIT_ORDER_ONLY, -5028 ME_RECVWINDOW_REJECT, -5029 MODIFICATION_MIN_NOTIONAL
USDM_PLACE_REJECTED = frozenset({
    '-2010', '-2020', '-2021', '-2022', '-2023', '-2024', '-2025', '-2026', '-2027',
    '-4001', '-4002', '-4003', '-4004', '-4005', '-4006', '-4007', '-4013', '-4014', '-4015', '-4016', '-4020',
    '-4023', '-4024', '-4029', '-4030', '-4031', '-4045', '-4060', '-4061', '-4062', '-4105', '-4106', '-4107',
    '-4118', '-4120', '-4131', '-4135', '-4137', '-4138', '-4139', '-4140', '-4141', '-4142', '-4144', '-4164',
    '-4183', '-4184', '-5021', '-5022', '-5025', '-5028', '-5029'})
INVALID_ORDER = frozenset({'-1013', '-1020', '-1100', '-1101', '-1102', '-1103', '-1104', '-1105', '-1106', '-1108',
                           '-1111', '-1114', '-1115', '-1116', '-1117', '-1118', '-1128', '-1130', '-1134'}) \
    | USDM_PLACE_REJECTED
