#!/usr/bin/env python3
"""
DeepBook Points Aggregator
Pulls user lists from Deeplense and Cetus, fetches their DeepBook points,
and shows Lotus vault usage including LP share holders.
"""

import asyncio
import csv
import os
import aiohttp
from typing import Dict, List, Set, Tuple
from dataclasses import dataclass, field


@dataclass
class VaultShareInfo:
    vault_pool_name: str
    share: float       # raw share units
    share_usd: float   # USD value = (share / total_shares) * vault_tvl


@dataclass
class UserData:
    address: str
    points: int = 0
    lotus_tvl: float = 0.0
    is_lotus_owner: bool = False
    is_lotus_lp: bool = False
    vault_shares: List[VaultShareInfo] = field(default_factory=list)

    @property
    def is_lotus_user(self) -> bool:
        return self.is_lotus_owner or self.is_lotus_lp

    @property
    def total_lp_tvl(self) -> float:
        """Total USD value of LP positions across all vaults."""
        return sum(vs.share_usd for vs in self.vault_shares)

    @property
    def total_lotus_tvl(self) -> float:
        """Combined Lotus TVL: owner TVL + LP TVL."""
        return self.lotus_tvl + self.total_lp_tvl


def native_to_ui(value: str | int | None, decimals: int = 6) -> float:
    """Convert raw on-chain integer to UI decimal (like nativeToUi in TS)."""
    if value is None:
        return 0.0
    raw = int(value)
    return raw / (10 ** decimals)


async def fetch_json(session: aiohttp.ClientSession, url: str) -> dict | list | None:
    """Fetch JSON from URL."""
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            if resp.status == 200:
                return await resp.json()
            print(f"Error fetching {url}: {resp.status}")
            return None
    except Exception as e:
        print(f"Exception fetching {url}: {e}")
        return None


async def rpc_get_object(session: aiohttp.ClientSession, object_id: str) -> dict | None:
    """Call Sui JSON-RPC sui_getObject."""
    url = "https://fullnode.mainnet.sui.io:443"
    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "sui_getObject",
        "params": [object_id, {"showContent": True}],
    }
    try:
        async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            if resp.status == 200:
                result = await resp.json()
                return result.get("result")
            print(f"RPC error for {object_id}: {resp.status}")
            return None
    except Exception as e:
        print(f"Exception in RPC for {object_id}: {e}")
        return None


def parse_vault_positions(vault_object: dict) -> Dict[str, float]:
    """Parse user_positions from a vault on-chain object. Returns {owner: share}."""
    try:
        fields = vault_object["data"]["content"]["fields"]
        user_positions = fields.get("user_positions", {}).get("fields", {}).get("contents", [])

        shares_by_owner: Dict[str, float] = {}
        for item in user_positions:
            owner_id = item.get("fields", {}).get("key")
            if not owner_id:
                continue
            value_fields = item.get("fields", {}).get("value", {})
            if isinstance(value_fields, dict):
                raw_share = (
                    value_fields.get("fields", {}).get("shares")
                    or value_fields.get("shares")
                    or 0
                )
            else:
                raw_share = 0
            shares_by_owner[owner_id] = native_to_ui(raw_share)

        return shares_by_owner
    except (KeyError, TypeError) as e:
        print(f"Error parsing vault positions: {e}")
        return {}


async def get_deeplense_users(session: aiohttp.ClientSession, limit: int = 50) -> List[str]:
    """Get top users from Deeplense API."""
    url = "https://deeplens.fun/api/leaderboard?timeRange=all"
    data = await fetch_json(session, url)
    
    if not data or "leaderboard" not in data:
        print("Failed to fetch Deeplense data")
        return []
    
    addresses = []
    for entry in data["leaderboard"][:limit]:
        addr = entry.get("address")
        if addr:
            addresses.append(addr)
    
    print(f"Fetched {len(addresses)} addresses from Deeplense")
    return addresses


async def get_cetus_users(session: aiohttp.ClientSession, limit: int = 50) -> List[str]:
    """Get top users from Cetus API."""
    url = f"https://api-sui.cetus.zone/v3/sui/deepbookv3/points/rank?begin=0&limit={limit}"
    data = await fetch_json(session, url)
    
    if not data or data.get("code") != 0:
        print("Failed to fetch Cetus data")
        return []
    
    addresses = []
    points_data = data.get("data", {}).get("points", [])
    for entry in points_data[:limit]:
        addr = entry.get("address")
        if addr:
            addresses.append(addr)
    
    print(f"Fetched {len(addresses)} addresses from Cetus")
    return addresses


async def get_lotus_vaults_and_shares(
    session: aiohttp.ClientSession,
) -> Tuple[Dict[str, float], Dict[str, List[VaultShareInfo]]]:
    """
    Get Lotus vault owners (with TVL) and all LP depositor shares per vault.
    Returns (vault_owners_tvl, user_vault_shares).
    """
    url = "https://app-api.lotusfinance.io/vault"
    data = await fetch_json(session, url)

    if not data:
        print("Failed to fetch Lotus vault data")
        return {}, {}

    vault_owners: Dict[str, float] = {}
    # user_address -> list of VaultShareInfo
    user_vault_shares: Dict[str, List[VaultShareInfo]] = {}

    # First pass: collect owner TVLs and vault metadata
    vault_meta = []  # (vault_id, pool_name, tvl)
    for vault in data:
        owner = vault.get("vaultOwnerId")
        tvl = vault.get("totalValueLocked", 0)
        vault_id = vault.get("vaultId")
        pool_name = vault.get("deepbookPool", {}).get("poolName", "?")
        if owner:
            vault_owners[owner] = vault_owners.get(owner, 0) + tvl
        if vault_id:
            vault_meta.append((vault_id, pool_name, tvl))

    print(f"Fetched {len(vault_owners)} Lotus vault owners, {len(vault_meta)} vaults")

    # Fetch on-chain vault objects in parallel for user positions
    tasks = [rpc_get_object(session, vid) for vid, _, _ in vault_meta]
    vault_objects = await asyncio.gather(*tasks)

    total_lps = 0
    for (vault_id, pool_name, vault_tvl), vault_obj in zip(vault_meta, vault_objects):
        if not vault_obj:
            continue
        positions = parse_vault_positions(vault_obj)
        total_shares = sum(positions.values())
        for owner_addr, share in positions.items():
            if share <= 0:
                continue
            # Calculate USD value: (user_share / total_shares) * vault_tvl
            share_usd = (share / total_shares * vault_tvl) if total_shares > 0 else 0.0
            user_vault_shares.setdefault(owner_addr, []).append(
                VaultShareInfo(vault_pool_name=pool_name, share=share, share_usd=share_usd)
            )
            total_lps += 1

    unique_lps = len(user_vault_shares)
    print(f"Fetched {total_lps} LP positions across {len(vault_meta)} vaults ({unique_lps} unique LPs)")

    return vault_owners, user_vault_shares


async def get_deepbook_points(session: aiohttp.ClientSession, addresses: List[str]) -> Dict[str, int]:
    """Get DeepBook points for given addresses."""
    if not addresses:
        return {}
    
    # Batch addresses in chunks of 50
    batch_size = 50
    all_points = {}
    
    for i in range(0, len(addresses), batch_size):
        batch = addresses[i:i + batch_size]
        addresses_param = ",".join(batch)
        url = f"https://deepbook-indexer.mainnet.mystenlabs.com/get_points?addresses={addresses_param}"
        
        data = await fetch_json(session, url)
        
        if data:
            for entry in data:
                addr = entry.get("address")
                points = entry.get("total_points", 0)
                if addr:
                    all_points[addr] = points
    
    print(f"Fetched points for {len(all_points)} addresses")
    return all_points


def format_address(address: str) -> str:
    """Shorten address for display."""
    if len(address) > 16:
        return f"{address[:8]}...{address[-6:]}"
    return address


def format_number(value: float) -> str:
    """Format number with commas."""
    if value >= 1000:
        return f"{value:,.0f}"
    elif value > 0:
        return f"{value:,.2f}"
    return "-"


async def main():
    print("=" * 100)
    print("DeepBook Points Aggregator")
    print("=" * 100)
    print()
    
    async with aiohttp.ClientSession() as session:
        # Fetch data in parallel
        deeplense_task = get_deeplense_users(session, limit=50)
        cetus_task = get_cetus_users(session, limit=50)
        lotus_task = get_lotus_vaults_and_shares(session)
        
        deeplense_users, cetus_users, (lotus_vaults, user_vault_shares) = await asyncio.gather(
            deeplense_task, cetus_task, lotus_task
        )
        
        # Combine and deduplicate addresses (include LP depositors too)
        all_addresses: Set[str] = set(deeplense_users) | set(cetus_users) | set(user_vault_shares.keys())
        unique_addresses = list(all_addresses)
        print(f"\nTotal unique addresses: {len(unique_addresses)}")
        
        # Fetch DeepBook points
        points_data = await get_deepbook_points(session, unique_addresses)
        
        # Build user data
        users: List[UserData] = []
        for addr in unique_addresses:
            user = UserData(
                address=addr,
                points=points_data.get(addr, 0),
                lotus_tvl=lotus_vaults.get(addr, 0),
                is_lotus_owner=addr in lotus_vaults,
                is_lotus_lp=addr in user_vault_shares,
                vault_shares=user_vault_shares.get(addr, []),
            )
            users.append(user)
        
        # Sort by points descending
        users.sort(key=lambda u: u.points, reverse=True)
        
        # --- Save full list to CSV ---
        script_dir = os.path.dirname(os.path.abspath(__file__))
        csv_path = os.path.join(script_dir, "deepbook_points_full.csv")
        
        with open(csv_path, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["rank", "address", "points", "lotus_type", "owner_tvl", "lp_tvl", "total_lotus_tvl", "vault_shares_detail"])
            for i, user in enumerate(users, 1):
                if user.is_lotus_owner and user.is_lotus_lp:
                    lotus_type = "owner+lp"
                elif user.is_lotus_owner:
                    lotus_type = "owner"
                elif user.is_lotus_lp:
                    lotus_type = "lp"
                else:
                    lotus_type = ""
                
                shares_detail = " | ".join(
                    f"{vs.vault_pool_name}:${vs.share_usd:.2f}" for vs in user.vault_shares
                ) if user.vault_shares else ""
                
                writer.writerow([
                    i,
                    user.address,
                    user.points,
                    lotus_type,
                    f"{user.lotus_tvl:.2f}" if user.is_lotus_owner else "",
                    f"{user.total_lp_tvl:.2f}" if user.is_lotus_lp else "",
                    f"{user.total_lotus_tvl:.2f}" if user.is_lotus_user else "",
                    shares_detail,
                ])
        
        print(f"\nFull list saved to {csv_path} ({len(users)} rows)")
        
        # --- Print top 50 to console with total Lotus TVL ---
        print()
        print("=" * 80)
        print(f"  Top 50 by DeepBook Points — Lotus TVL (Owner + LP Shares)")
        print("=" * 80)
        print(f"{'Rank':<6}{'Address':<24}{'Points':>12}{'Lotus TVL':>16}")
        print("-" * 80)
        
        for i, user in enumerate(users[:50], 1):
            if user.is_lotus_owner and user.is_lotus_lp:
                prefix = "🪷 "
            elif user.is_lotus_lp:
                prefix = "🌱 "
            elif user.is_lotus_owner:
                prefix = "🪷 "
            else:
                prefix = "   "
            
            addr_display = format_address(user.address)
            points_display = format_number(user.points)
            
            tvl_display = format_number(user.total_lotus_tvl) if user.is_lotus_user else "-"
            
            print(f"{i:<6}{prefix}{addr_display:<21}{points_display:>12}{tvl_display:>16}")
        
        print("=" * 80)
        
        # Summary stats
        lotus_owners = [u for u in users if u.is_lotus_owner]
        lotus_lps = [u for u in users if u.is_lotus_lp]
        lotus_any = [u for u in users if u.is_lotus_user]
        total_points = sum(u.points for u in users)
        lotus_points = sum(u.points for u in lotus_any)
        
        print(f"\nSummary:")
        print(f"  Total users: {len(users)}")
        print(f"  Lotus vault owners: {len(lotus_owners)}")
        print(f"  Lotus LP depositors: {len(lotus_lps)}")
        print(f"  Lotus users (any): {len(lotus_any)} ({len(lotus_any)/len(users)*100:.1f}%)")
        print(f"  Total points: {total_points:,}")
        if total_points > 0:
            print(f"  Lotus user points: {lotus_points:,} ({lotus_points/total_points*100:.1f}% of total)")
        
        print(f"\nLegend: 🪷 = Vault Owner  🌱 = LP Depositor")


if __name__ == "__main__":
    asyncio.run(main())
