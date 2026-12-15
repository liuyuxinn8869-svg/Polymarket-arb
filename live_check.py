"""实盘前只读检查：验证 geoblock、私钥、认证、余额和授权。
绝不下单——这个脚本只有读操作。开 DRY_RUN=false 之前先跑它。

用法：
    python3 live_check.py
"""
import sys

from config import cfg
from gamma_check import apply_geoblock_result, check_geoblock


def main():
    geo = apply_geoblock_result(check_geoblock(), dry_run=False)
    if not geo.ok:
        raise SystemExit("geoblock 检查未明确通过，停止实盘前检查。")

    if not cfg.private_key:
        print("错误：.env 里还没填 PRIVATE_KEY")
        sys.exit(1)
    try:
        from eth_account import Account
        from polymarket import SecureClient
    except ImportError:
        print("错误：还没装 SDK，先运行 pip install polymarket-client --break-system-packages（需要 Python >= 3.11）")
        sys.exit(1)

    # 1. 私钥能推出地址（不触网）
    addr = Account.from_key(cfg.private_key).address
    print(f"[1/3] 私钥有效，控制地址: {addr}")

    # 2. 一步完成认证 + API 凭证派生 + 钱包类型识别（触网，只读）。
    #    Deposit Wallet 账户由 SDK 自动走 POLY_1271，无需手动设 SIGNATURE_TYPE。
    client = SecureClient.create(
        private_key=cfg.private_key,
        wallet=cfg.funder_address or None,
    )
    print(f"[2/3] API 凭证派生成功；钱包 {client.wallet}（类型 {client.wallet_type}）")

    # 3. 查抵押品余额和授权（只读）
    ba = client.get_balance_allowance(asset_type="COLLATERAL")
    print(f"[3/3] 抵押品余额/授权: {ba}")
    try:
        raw = str(ba.balance)
        # 原始 6 位小数单位（整数串）或已是十进制 pUSD 都兼容
        balance = (int(raw) / 1e6) if raw.isdigit() else float(raw)
        print(f"      可用余额约: {balance:.2f} USDC 等值")
        if balance <= 0:
            print("      警告：余额为 0，先充值再开实盘！")
    except Exception:
        pass

    print("\n只读检查完成。不要在 geoblock 未明确通过时把 DRY_RUN 改为 false。")
    print("即使检查通过，也不代表实盘能按盘口成交，也不构成开实盘建议。")


if __name__ == "__main__":
    main()
