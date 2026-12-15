"""配置：私钥走环境变量，绝不写进代码。Unix 上 chmod 600 .env；Windows 上用 icacls 收紧权限。"""
import math
import os
from dataclasses import dataclass, field
from dotenv import load_dotenv

load_dotenv()

_TRUE_BOOL_WORDS = {"true", "1", "yes", "on"}
_FALSE_BOOL_WORDS = {"false", "0", "no", "off"}


def _env_nonneg_float(name: str) -> float:
    """Missing/empty -> 0.0 (disabled). Invalid or negative -> 0.0 and log."""
    raw = os.getenv(name)
    if raw is None or str(raw).strip() == "":
        return 0.0
    try:
        value = float(str(raw).strip())
    except ValueError:
        print(f"[配置] {name}={raw!r} 不是数字，按未启用（0）处理")
        return 0.0
    if value != value or value < 0 or value == float("inf"):
        print(f"[配置] {name}={raw!r} 非法，按未启用（0）处理")
        return 0.0
    return value


def _env_number(name: str, raw, default, *, integer: bool = False, nonfinite=None):
    """统一的数值配置解析。

    *raw* 是 os.getenv(name, "<默认值>") 的结果：未设置时就是默认值字符串。
    - 未设置：使用默认值，不告警（风控项未设置 = 0 = 不限制，保持原设计）。
    - 空白、非数字、负数、整型参数写成非整数：
      回落到该参数的默认值并打印告警。空白不会被当成 0。
    - NaN / Inf：按“未启用”处理。*nonfinite* 为 None 时回落到默认值；
      给出数值时使用该数值（SIZE_FRACTION 用 0：预算为 0，不开新仓）。
    - 合法的 0 与合法的正数原样保留，与旧的 float()/int() 结果一致。
    """
    text = "" if raw is None else str(raw).strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in ("'", '"'):
        text = text[1:-1].strip()

    def fallback(reason: str):
        print(f"[配置] {name}={str(raw)!r} {reason}，回落到默认值 {default}")
        return default

    if text == "":
        return fallback("为空")
    try:
        value = float(text)
    except (ValueError, OverflowError):
        return fallback("不是数字")
    if not math.isfinite(value):
        if nonfinite is None:
            return fallback("是 NaN/Inf")
        print(f"[配置] {name}={str(raw)!r} 是 NaN/Inf，按未启用（{nonfinite}）处理")
        return nonfinite
    if value < 0:
        return fallback("是负数")
    if integer:
        if not value.is_integer():
            return fallback("不是整数")
        return int(value)
    return value


def parse_bool_setting(name: str, raw, *, default: bool, unrecognized: bool) -> bool:
    """Strict-but-forgiving boolean parsing for safety switches.

    Strips whitespace (and one pair of surrounding quotes) and compares
    case-insensitively: true/1/yes/on -> True, false/0/no/off -> False.
    Missing or empty -> *default*. Anything else is unrecognized: return
    *unrecognized* and log it, never silently.
    """
    if raw is None:
        return default
    text = str(raw).strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in ("'", '"'):
        text = text[1:-1].strip()
    lowered = text.lower()
    if lowered == "":
        return default
    if lowered in _TRUE_BOOL_WORDS:
        return True
    if lowered in _FALSE_BOOL_WORDS:
        return False
    print(
        f"[配置] {name}={str(raw)!r} 无法识别为布尔值"
        f"（可识别：true/1/yes/on、false/0/no/off），按 {str(unrecognized).lower()} 处理"
        + ("（保持空跑，不会因此进入实盘）" if name == "DRY_RUN" and unrecognized else "")
    )
    return unrecognized


def _env_bool(name: str, *, default: bool, unrecognized: bool) -> bool:
    return parse_bool_setting(
        name, os.getenv(name), default=default, unrecognized=unrecognized,
    )


@dataclass
class Config:
    # ---- 模式开关 ----
    # 去首尾空格、大小写不敏感：true/1/yes/on 为空跑，false/0/no/off 为实盘。
    # 无法识别的写法一律保持空跑（fail closed），并打印日志。
    dry_run: bool = field(default_factory=lambda: _env_bool("DRY_RUN", default=True, unrecognized=True))

    # ---- 钱包（仅实盘需要）----
    private_key: str = os.getenv("PRIVATE_KEY", "")
    funder_address: str = os.getenv("FUNDER_ADDRESS", "")
    signature_type: int = _env_number("SIGNATURE_TYPE", os.getenv("SIGNATURE_TYPE", "0"), 0, integer=True)

    # ---- 风控限额（0 表示该项不限制）----
    max_position_per_market: float = _env_number("MAX_POSITION_PER_MARKET", os.getenv("MAX_POSITION_PER_MARKET", "0"), 0.0)
    max_daily_exposure: float = _env_number("MAX_DAILY_EXPOSURE", os.getenv("MAX_DAILY_EXPOSURE", "0"), 0.0)
    min_price: float = _env_number("MIN_PRICE", os.getenv("MIN_PRICE", "0.01"), 0.01)
    max_price: float = _env_number("MAX_PRICE", os.getenv("MAX_PRICE", "0.99"), 0.99)
    max_orders_per_minute: int = _env_number("MAX_ORDERS_PER_MINUTE", os.getenv("MAX_ORDERS_PER_MINUTE", "0"), 0, integer=True)
    max_consecutive_errors: int = _env_number("MAX_CONSECUTIVE_ERRORS", os.getenv("MAX_CONSECUTIVE_ERRORS", "5"), 5, integer=True)

    # ---- 套利策略参数 ----
    starting_cash: float = _env_number("STARTING_CASH", os.getenv("STARTING_CASH", "100"), 100.0)    # dry-run 账本初始现金
    size_fraction: float = _env_number("SIZE_FRACTION", os.getenv("SIZE_FRACTION", "0.05"), 0.05, nonfinite=0.0)   # 单次开仓最多用权益的 5%（与纸面同一规则，亦为单笔资金占用上限）
    # 15 分钟及其它窗口：距结束少于此秒数不再开新仓。5 分钟另见 ENTRY_GUARD_SEC_5M。
    entry_guard_sec: int = _env_number("ENTRY_GUARD_SEC", os.getenv("ENTRY_GUARD_SEC", "120"), 120, integer=True)
    # 仅 5 分钟盘的入场时间护栏。实际秒数 = max(ENTRY_GUARD_SEC, 本值)。
    # 默认 180：结束前 3 分钟不再开第一腿；不是关闭 5 分钟盘。已有 .env 即使不写这一项也会生效。
    entry_guard_sec_5m: int = _env_number("ENTRY_GUARD_SEC_5M", os.getenv("ENTRY_GUARD_SEC_5M", "180"), 180, integer=True)
    # 第一腿卖一上限。合价过关也不能先买超过该价的一侧。默认 0.60，用于挡住约 0.72 的偏贵首腿。
    # 0 表示不限制。已有 .env 即使不写这一项，也会用 0.60。
    first_leg_max_price: float = _env_number("FIRST_LEG_MAX_PRICE", os.getenv("FIRST_LEG_MAX_PRICE", "0.60"), 0.60)
    # 保留该配置项以兼容旧 .env，但第一腿选边已改回原规则（比较卖一挂单量，
    # 一样薄或 Up 更薄则买 Up），不再用该比例，也不再回退到更便宜一侧。
    first_leg_thin_ratio: float = _env_number("FIRST_LEG_THIN_RATIO", os.getenv("FIRST_LEG_THIN_RATIO", "1.5"), 1.5)
    # 第一腿反向选边：true 时买更厚一侧（数量相等则买 Down）；false/缺省保持原规则（更薄优先，相等买 Up）。
    # 仍是 FAK 买第一腿；选中侧过不了价格上限/可撤出/对侧深度时不回退到另一侧。
    reverse_first_leg: bool = os.getenv("REVERSE_FIRST_LEG", "false").lower() == "true"
    # 开第一腿前，对侧卖一挂单量须至少为拟开份额的该倍数；不够则该侧不开，不缩小份额。
    second_leg_depth_mult: float = _env_number("SECOND_LEG_DEPTH_MULT", os.getenv("SECOND_LEG_DEPTH_MULT", "1.5"), 1.5)
    # 开仓前，扣费净边缘（与 MIN_NET_EDGE 同一口径）必须连续达标的秒数。默认 2.5。
    # 闪现的边缘不算；中断后重新计时。已有 .env 即使不写这一项，也会用 2.5。
    # 0 或无效值回落到默认，不会关闭该过滤。
    edge_persist_sec: float = _env_number("EDGE_PERSIST_SEC", os.getenv("EDGE_PERSIST_SEC", "2.5"), 2.5)
    # 开仓前观察两腿中间价和卖一的秒数。默认 5。设为 0 则关闭该稳定窗。
    # 已有 .env 不写也会用 5；只有显式写成 0 才会关闭。
    edge_stability_sec: float = _env_number("EDGE_STABILITY_SEC", os.getenv("EDGE_STABILITY_SEC", "5"), 5.0)
    # 该观察窗内每腿中间价或卖一允许的最大波幅。默认 0.01。中间价或卖一任一超限则不开。
    # 已有 .env 不写也会用 0.01。
    edge_stability_max_move: float = _env_number("EDGE_STABILITY_MAX_MOVE", os.getenv("EDGE_STABILITY_MAX_MOVE", "0.01"), 0.01)
    # 盘口样本之间（或最后一次样本到现在）超过该秒数，视为观察中断：
    # 持续性计时重新开始，稳定性窗口不得把中断前的点当成连续观察。
    # 默认 8 秒：大于正常 WebSocket 间隔和 REST 兜底轮询（POLL_INTERVAL 默认 2），
    # 也大于持续 2.5 秒和稳定 5 秒两个观察窗，因此隔了很久的两三点无法拼成连续窗口；
    # 同时低于 REST 校对间隔（REST_RESYNC_SEC 默认 30），只靠 30 秒快照不能过关。
    # 断线重连或跳过过期盘口造成的空档同样会中断。已有 .env 不写也会用 8。
    # 0 或无效值回落到默认，不会关闭该过滤。
    edge_sample_gap_sec: float = _env_number("EDGE_SAMPLE_GAP_SEC", os.getenv("EDGE_SAMPLE_GAP_SEC", "8"), 8.0)
    # 同时存在的未完成第一腿/未对冲库存上限。0 表示不限制。默认 1，与实盘 .env 和 .env.example 一致，避免漏写配置时叠开第一腿。
    max_pending_legs: int = _env_number("MAX_PENDING_LEGS", os.getenv("MAX_PENDING_LEGS", "1"), 1, integer=True)

    # ---- 18:30 逆选择/熔断设置（从环境变量读取；与当时程序行为对齐）----
    # 入场：扣费净残余再减去第二腿滑点缓冲后，必须 >= 每股 min_net_edge × 份额。
    # 不要把这个门槛调低；滑点缓冲是代码里的小恒量，不是本环境变量。
    min_net_edge: float = _env_number("MIN_NET_EDGE", os.getenv("MIN_NET_EDGE", "0.02"), 0.02)
    # 第二腿暂时补不上时，最多等到此秒数再撤腿（仅 HOLD_TO_SETTLEMENT=false）。
    # 价差已消失或明显变差则立刻撤，不等满。价差仍在且还能补腿时，可等到代码里的硬上限
    # （PENDING_WAIT_HARD_CAP_SEC），不在此秒数强制撤。HOLD_TO_SETTLEMENT=true 时超时不撤腿。
    pending_timeout_sec: float = _env_number("PENDING_TIMEOUT_SEC", os.getenv("PENDING_TIMEOUT_SEC", "20"), 20.0)
    # 撤腿分步滑点的环境上限。实际让价 = min(代码上限 0.08, 本值)，避免更高的 .env 值一次性生效。
    unwind_max_slip: float = _env_number("UNWIND_MAX_SLIP", os.getenv("UNWIND_MAX_SLIP", "0.05"), 0.05)
    # 资产白名单（逗号分隔，如 "btc,eth"）；空字符串 = 不限制。
    market_allowlist: str = os.getenv("MARKET_ALLOWLIST", "btc,eth")
    # 相对「Asia/Shanghai 当日开始时已实现」的亏损达到此值（USDC）后当天不再开新仓（0 = 不限制）。
    # 锚点写入 risk_state，同一日历日重启不得重定基准。补腿仍可跑；HOLD_TO_SETTLEMENT 开启时也不会因熔断去撤已有库存。
    # 这不是 MAX_DAILY_EXPOSURE（那是当日开仓名义敞口上限）。
    daily_loss_limit: float = _env_number("DAILY_LOSS_LIMIT", os.getenv("DAILY_LOSS_LIMIT", "5"), 5.0)
    # 第一腿成交后：能补第二腿就补；补不上也不撤第一腿，持有到官方结算/赎回。
    # true 时关闭所有主动撤腿（含超时、现金不够、补腿更差、分步 FAK 撤腿、第二腿超填余量）。
    # 挂起超时不再触发撤腿，只是继续等补腿或等到结算。默认 false；香港实盘在对冲失败后应主动撤腿，故 .env 用 false。
    # 同样去首尾空格、大小写不敏感识别 true/1/yes/on 与 false/0/no/off；无法识别时保持默认 false 并打印日志。
    hold_to_settlement: bool = field(
        default_factory=lambda: _env_bool("HOLD_TO_SETTLEMENT", default=False, unrecognized=False)
    )

    # ---- 空跑下单延迟（仅 dry-run 生效；实盘忽略）----
    # 模拟 FAK 成交前等待的秒数，等待结束后重新读取当时观察到的盘口再模拟成交。
    # 默认空 = 不启用（0）。只有显式设置 DRY_RUN_ORDER_LATENCY_SEC 为正数才启用；
    # 该数值必须来自实测（历史实盘从决定下单到回报的耗时），不要拍一个数。
    dry_run_order_latency_sec: float = field(default_factory=lambda: _env_nonneg_float("DRY_RUN_ORDER_LATENCY_SEC"))

    # ---- 运行参数 ----
    # 盘口主源是官方市场 WebSocket。POLL_INTERVAL 只用于 WS 断开或过期时的 REST 兜底轮询。
    poll_interval: float = _env_number("POLL_INTERVAL", os.getenv("POLL_INTERVAL", "2"), 2.0)
    # WS 正常时定期用 REST 快照校对，与纸面 collector 的 30 秒一致。
    rest_resync_sec: float = _env_number("REST_RESYNC_SEC", os.getenv("REST_RESYNC_SEC", "30"), 30.0)

    def validate(self):
        if not self.dry_run:
            if not self.private_key:
                raise ValueError("实盘模式必须设置 PRIVATE_KEY")
            if self.signature_type == 1 and not self.funder_address:
                raise ValueError("邮箱/Magic 账户（SIGNATURE_TYPE=1）必须设置 FUNDER_ADDRESS")


cfg = Config()
