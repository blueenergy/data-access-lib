"""Shared metadata for the global-market symbols shown on the dashboard.

Single source of truth for display names, category, exchange, trading
session, short description, A-share linkage and related symbols.  The API
layer (``quantFinance``) renders it via
``GET /api/global-market/{symbol}/info``; ``quantAnalyzer`` can reuse it
instead of keeping its own ``TICKERS`` map.

Descriptions are intentionally short — they are shown in a compact header
above the K-line chart, not as long-form research notes.  Keep the
"direction note" (e.g. USD/CNH up = RMB depreciation) close to the data so
the chart cannot be read with the wrong sign.
"""
from __future__ import annotations

from typing import Any, Dict, List

CATEGORY_LABELS: Dict[str, str] = {
    "us_index": "美股指数",
    "us_futures": "美股期货",
    "broad_etf": "宽基ETF",
    "sector_etf": "行业ETF",
    "semis": "半导体",
    "tech_giant": "科技龙头",
    "ai_theme": "AI主题",
    "enterprise_software": "企业软件",
    "china_concept": "中概股",
    "hk_asia": "港股/亚洲",
    "country_etf": "国家ETF",
    "commodity": "商品期货",
    "forex": "外汇",
    "bond_yield": "美债收益率",
    "volatility": "波动率",
    "crypto": "加密货币",
    "a_share_index": "A股指数",
    "other": "其他",
}

_US_SESSION = "22:30–05:00（冬令时；夏令时 21:30–04:00）"

_SESSION_BY_EXCHANGE: Dict[str, str] = {
    "NASDAQ": _US_SESSION,
    "NYSE": _US_SESSION,
    "NYSE Arca": _US_SESSION,
    "CBOE": _US_SESSION,
    "S&P Dow Jones Indices": _US_SESSION,
    "FTSE Russell": _US_SESSION,
    "CME": "近 24 小时（CME Globex）",
    "COMEX": "近 24 小时（COMEX）",
    "NYMEX": "近 24 小时（NYMEX）",
    "ICE": "近 24 小时（ICE）",
    "HKEX": "09:30–12:00 / 13:00–16:00",
    "TSE": "08:00–10:30 / 11:30–14:00",
    "KRX": "08:00–14:30",
    "TWSE": "09:00–13:30",
    "SSE": "09:30–11:30 / 13:00–15:00",
    "OTC": "近 24 小时（周一至周五）",
    "Crypto": "7×24",
}

_CURRENCY_BY_EXCHANGE: Dict[str, str] = {
    "NASDAQ": "USD",
    "NYSE": "USD",
    "NYSE Arca": "USD",
    "CBOE": "USD",
    "S&P Dow Jones Indices": "USD",
    "FTSE Russell": "USD",
    "CME": "USD",
    "COMEX": "USD",
    "NYMEX": "USD",
    "ICE": "USD",
    "HKEX": "HKD",
    "TSE": "JPY",
    "KRX": "KRW",
    "TWSE": "TWD",
    "SSE": "CNY",
    "Crypto": "USD",
}

_UNIT_BY_CATEGORY: Dict[str, str] = {
    "us_index": "点",
    "us_futures": "点",
    "broad_etf": "美元",
    "sector_etf": "美元",
    "semis": "美元",
    "tech_giant": "美元",
    "ai_theme": "美元",
    "enterprise_software": "美元",
    "china_concept": "美元",
    "hk_asia": "点",
    "country_etf": "美元",
    "commodity": "",
    "forex": "",
    "bond_yield": "%",
    "volatility": "点",
    "crypto": "美元/枚",
    "a_share_index": "点",
}

_A_SHARE_LINK_BY_CATEGORY: Dict[str, str] = {
    "us_index": "美股风险偏好/成长风格的隔夜读数；看方向与幅度。",
    "us_futures": "期货领先现货，隔夜方向可作 A 股开盘风险偏好的参考。",
    "broad_etf": "美股宽基风险偏好的参考。",
    "sector_etf": "映射 A 股对应行业板块的情绪。",
    "semis": "A 股半导体/算力链的隔夜锚点。",
    "tech_giant": "影响 A 股 AI/消费电子/软件链的情绪。",
    "ai_theme": "AI 主题情绪背景；与 QQQ 高度重叠，不作单独信号。",
    "enterprise_software": "映射 A 股软件/云计算/数据要素。",
    "china_concept": "中概股 → 港股互联网 → A 股相关主题的情绪传导。",
    "hk_asia": "港股/亚洲科技与出口链的隔夜参考。",
    "country_etf": "对应国家市场的美元计价代理。",
    "commodity": "映射 A 股对应资源/成本板块；注意品种单位。",
    "forex": "美元/人民币方向影响外资流向与出口链。",
    "bond_yield": "美债利率影响 A 股估值/成长风格（贴现率）。",
    "volatility": "风险偏好温度计；上升通常对应风险厌恶。",
    "crypto": "全球风险偏好/加密概念的参考，不是 A 股直接映射。",
    "a_share_index": "A 股基准，不是隔夜品种。",
}


_RAW_SYMBOLS: Dict[str, Dict[str, Any]] = {
    # ------------------------------------------------------------------
    # US indices
    # ------------------------------------------------------------------
    "^IXIC": dict(
        name_cn="纳斯达克综合指数",
        name_en="Nasdaq Composite",
        category="us_index",
        exchange="NASDAQ",
        description="覆盖 NASDAQ 全部上市股票的市值加权指数，科技/成长权重高。",
        a_share_link="映射 AI/算力/半导体、成长风格；只读隔夜方向与幅度。",
        related=["NQ=F", "QQQ", "^SOX", "SMH"],
    ),
    "^GSPC": dict(
        name_cn="标普500指数",
        name_en="S&P 500",
        category="us_index",
        exchange="S&P Dow Jones Indices",
        description="美股大盘基准，覆盖 500 家大型公司，行业分布比纳指均衡。",
        a_share_link="美股整体风险偏好的基准；对 A 股是情绪背景，不是直接映射。",
        related=["ES=F", "SPY", "^VIX"],
    ),
    "^DJI": dict(
        name_cn="道琼斯工业平均指数",
        name_en="Dow Jones Industrial Average",
        category="us_index",
        exchange="S&P Dow Jones Indices",
        description="30 家大型蓝筹公司的价格加权指数，偏传统工业/金融/消费。",
        a_share_link="观察美股价值/蓝筹风格；对 A 股低估值蓝筹有情绪参考。",
        related=["YM=F", "SPY", "ES=F"],
    ),
    "^RUT": dict(
        name_cn="罗素2000指数",
        name_en="Russell 2000",
        category="us_index",
        exchange="FTSE Russell",
        description="美股小盘股基准，对利率和信用环境更敏感。",
        a_share_link="小盘/成长风险偏好的参考；利率上行时通常更弱。",
        related=["RTY=F", "NQ=F"],
    ),
    "^VIX": dict(
        name_cn="VIX恐慌指数",
        name_en="CBOE Volatility Index",
        category="volatility",
        exchange="CBOE",
        value_kind="volatility",
        description="标普500 30 天隐含波动率，市场对短期波动的定价。",
        a_share_link="风险厌恶温度计；VIX 快速上升通常对应 A 股风险偏好承压。",
        direction_note="数值上升 = 风险厌恶；20 附近≈长期均值，>30 压力，>40 危机。",
        related=["^GSPC", "^OVX", "^GVZ"],
    ),
    "^SOX": dict(
        name_cn="费城半导体指数",
        name_en="PHLX Semiconductor Index",
        category="semis",
        exchange="NASDAQ",
        unit="点",
        description="30 家美国半导体公司市值加权指数，是全球半导体周期的核心读数。",
        a_share_link="A 股半导体/算力链最直接的隔夜锚点。",
        related=["SOXX", "SMH", "TSM", "ASML", "MU", "AVGO", "ARM"],
    ),

    # ------------------------------------------------------------------
    # US broad / sector ETFs
    # ------------------------------------------------------------------
    "SPY": dict(
        name_cn="标普500 ETF",
        name_en="SPDR S&P 500 ETF Trust",
        category="broad_etf",
        exchange="NYSE Arca",
        description="跟踪 S&P 500，全球规模最大的 ETF，流动性和期权市场最活跃。",
        a_share_link="美股大盘风险偏好的代理；与 ^GSPC 同步。",
        related=["^GSPC", "ES=F", "^VIX"],
    ),
    "QQQ": dict(
        name_cn="纳斯达克100 ETF",
        name_en="Invesco QQQ Trust",
        category="broad_etf",
        exchange="NASDAQ",
        description="跟踪 Nasdaq-100，集中于大型科技/成长公司。",
        a_share_link="A 股科技成长风格的隔夜参考；与 ^IXIC/NQ=F 同步。",
        related=["^IXIC", "NQ=F", "XLK"],
    ),
    "XLK": dict(
        name_cn="科技板块 ETF",
        name_en="Technology Select Sector SPDR",
        category="sector_etf",
        exchange="NYSE Arca",
        description="跟踪标普500信息技术板块，重仓软件/硬件/半导体龙头。",
        a_share_link="映射 A 股计算机/电子/半导体板块情绪。",
        related=["QQQ", "^SOX", "SMH"],
    ),
    "XLE": dict(
        name_cn="能源板块 ETF",
        name_en="Energy Select Sector SPDR",
        category="sector_etf",
        exchange="NYSE Arca",
        description="跟踪标普500能源板块，重仓石油/天然气公司。",
        a_share_link="映射 A 股石油石化/煤炭/油服。",
        related=["CL=F", "BZ=F"],
    ),
    "XLF": dict(
        name_cn="金融板块 ETF",
        name_en="Financial Select Sector SPDR",
        category="sector_etf",
        exchange="NYSE Arca",
        description="跟踪标普500金融板块，重仓银行/保险/资本市场。",
        a_share_link="映射 A 股银行/保险/券商情绪；受利率曲线影响。",
        related=["^TNX", "^TYX"],
    ),
    "XLV": dict(
        name_cn="医疗保健板块 ETF",
        name_en="Health Care Select Sector SPDR",
        category="sector_etf",
        exchange="NYSE Arca",
        description="跟踪标普500医疗保健板块，重仓药企/器械/服务。",
        a_share_link="映射 A 股医药/医疗器械/创新药。",
        related=[],
    ),
    "XLI": dict(
        name_cn="工业板块 ETF",
        name_en="Industrial Select Sector SPDR",
        category="sector_etf",
        exchange="NYSE Arca",
        description="跟踪标普500工业板块，重仓机械/运输/国防。",
        a_share_link="映射 A 股机械/军工/高端制造。",
        related=["BOTZ"],
    ),
    "XLU": dict(
        name_cn="公用事业板块 ETF",
        name_en="Utilities Select Sector SPDR",
        category="sector_etf",
        exchange="NYSE Arca",
        description="跟踪标普500公用事业板块，防御属性强、对利率敏感。",
        a_share_link="映射 A 股电力/公用事业；利率上行时通常承压。",
        related=["^TNX"],
    ),
    "XLRE": dict(
        name_cn="房地产板块 ETF",
        name_en="Real Estate Select Sector SPDR",
        category="sector_etf",
        exchange="NYSE Arca",
        description="跟踪标普500房地产板块，REITs 为主，对利率敏感。",
        a_share_link="映射 A 股地产/REITs；利率上行时通常承压。",
        related=["^TNX"],
    ),
    "ARKK": dict(
        name_cn="颠覆性创新 ETF",
        name_en="ARK Innovation ETF",
        category="sector_etf",
        exchange="NYSE Arca",
        description="主动管理型 ETF，集中于颠覆性创新/成长股，波动大。",
        a_share_link="全球成长/创新风险偏好的温度计；不是 A 股直接映射。",
        related=["QQQ", "ARKW"],
    ),

    # ------------------------------------------------------------------
    # Semiconductors
    # ------------------------------------------------------------------
    "SOXX": dict(
        name_cn="半导体 ETF",
        name_en="iShares Semiconductor ETF",
        category="semis",
        exchange="NASDAQ",
        description="跟踪美国半导体公司，覆盖设计/制造/设备。",
        a_share_link="A 股半导体链的隔夜锚点；与 ^SOX/SMH 同步。",
        related=["^SOX", "SMH", "TSM", "ASML"],
    ),
    "SMH": dict(
        name_cn="半导体 ETF",
        name_en="VanEck Semiconductor ETF",
        category="semis",
        exchange="NASDAQ",
        description="跟踪 25 家最大半导体公司，台积电/英伟达权重高。",
        a_share_link="A 股半导体/算力链的隔夜锚点。",
        related=["^SOX", "SOXX", "TSM", "NVDA"],
    ),

    # ------------------------------------------------------------------
    # Rates / volatility
    # ------------------------------------------------------------------
    "^TNX": dict(
        name_cn="10年期美债收益率",
        name_en="CBOE 10Y Treasury Yield Index",
        category="bond_yield",
        exchange="CBOE",
        value_kind="yield",
        session="近 24 小时（CBOT 收益率）",
        description="美国 10 年期国债收益率（%），全球资产定价的贴现率锚。",
        a_share_link="利率上行 → 成长股估值压力；下行 → 成长/久期资产相对受益。",
        direction_note="数值是收益率（%），不是价格；上升 = 利率上行。",
        related=["^TYX", "^VIX", "XLF"],
    ),
    "^TYX": dict(
        name_cn="30年期美债收益率",
        name_en="CBOE 30Y Treasury Yield Index",
        category="bond_yield",
        exchange="CBOE",
        value_kind="yield",
        session="近 24 小时（CBOT 收益率）",
        description="美国 30 年期国债收益率（%），长端利率/期限溢价的读数。",
        a_share_link="长端利率影响全球久期资产与 A 股成长风格。",
        direction_note="数值是收益率（%），不是价格；上升 = 利率上行。",
        related=["^TNX", "XLF"],
    ),
    "^OVX": dict(
        name_cn="原油 ETF 隐含波动率",
        name_en="CBOE Crude Oil ETF Volatility Index",
        category="volatility",
        exchange="CBOE",
        value_kind="volatility",
        description="原油 ETF 的隐含波动率，能源/地缘冲击的温度。",
        a_share_link="能源板块风险的背景；单独高而 VIX 不高时，风险更可能局限在能源端。",
        direction_note="数值上升 = 能源端不确定性上升。",
        related=["CL=F", "^VIX"],
    ),
    "^GVZ": dict(
        name_cn="黄金 ETF 隐含波动率",
        name_en="CBOE Gold ETF Volatility Index",
        category="volatility",
        exchange="CBOE",
        value_kind="volatility",
        description="黄金 ETF 的隐含波动率，避险/宏观不确定性的温度。",
        a_share_link="与 VIX 同升常见于广义 risk-off；单独升可能是通胀/地缘对冲。",
        direction_note="数值上升 = 避险/不确定性上升。",
        related=["GC=F", "^VIX"],
    ),

    # ------------------------------------------------------------------
    # FX
    # ------------------------------------------------------------------
    "DX-Y.NYB": dict(
        name_cn="美元指数",
        name_en="US Dollar Index",
        category="forex",
        exchange="ICE",
        currency="USD",
        value_kind="fx",
        description="美元对一篮子主要货币的贸易加权指数。",
        a_share_link="美元走强 → 新兴市场资金压力/有色承压；走弱 → 风险资产相对受益。",
        direction_note="数值上升 = 美元走强。",
        related=["USDCNH=X", "USDJPY=X", "GC=F"],
    ),
    "USDCNH=X": dict(
        name_cn="离岸人民币",
        name_en="USD/CNH",
        category="forex",
        exchange="OTC",
        currency="CNH",
        value_kind="fx",
        data_source="tushare fx_daily",
        description="美元兑离岸人民币汇率，反映离岸市场对人民币的定价。",
        a_share_link="数值上升（人民币贬值）→ 外资流出压力/出口链相对受益。",
        direction_note="数值上升 = 人民币贬值。",
        related=["DX-Y.NYB", "CNY=X"],
    ),
    "USDJPY=X": dict(
        name_cn="美元/日元",
        name_en="USD/JPY",
        category="forex",
        exchange="OTC",
        currency="JPY",
        value_kind="fx",
        description="美元兑日元，全球套息交易（carry trade）的核心温度计。",
        a_share_link="日元快速贬值/套息平仓会放大全球 risk-off，间接影响 A 股风险偏好。",
        direction_note="数值上升 = 美元走强/日元贬值。",
        related=["DX-Y.NYB", "^N225"],
    ),
    "CNY=X": dict(
        name_cn="在岸人民币",
        name_en="USD/CNY",
        category="forex",
        exchange="OTC",
        currency="CNY",
        value_kind="fx",
        description="美元兑在岸人民币汇率，反映境内市场的人民币定价。",
        a_share_link="与离岸人民币一起观察外资流向与出口链。",
        direction_note="数值上升 = 人民币贬值。",
        related=["USDCNH=X", "DX-Y.NYB"],
    ),

    # ------------------------------------------------------------------
    # Global / Asian indices and country ETFs
    # ------------------------------------------------------------------
    "^N225": dict(
        name_cn="日经225",
        name_en="Nikkei 225",
        category="hk_asia",
        exchange="TSE",
        description="日本 225 家大型公司的价格加权指数，科技/出口权重高。",
        a_share_link="日本科技/半导体设备 → A 股半导体设备/材料；也是亚洲风险偏好的读数。",
        related=["EWJ", "^KS11", "^TWII"],
    ),
    "^HSI": dict(
        name_cn="恒生指数",
        name_en="Hang Seng Index",
        category="hk_asia",
        exchange="HKEX",
        description="香港股市基准，金融/地产/科技权重高。",
        a_share_link="港股科技/互联网 → A 股科技与中概相关主题；对 A 股开盘情绪传导直接。",
        related=["HSTECH.HK", "^HSCE", "FXI"],
    ),
    "HSTECH.HK": dict(
        name_cn="恒生科技指数",
        name_en="Hang Seng TECH Index",
        category="hk_asia",
        exchange="HKEX",
        data_source="tushare index_global",
        description="香港上市的 30 家最大科技公司，互联网/电商/硬件为主。",
        a_share_link="A 股科技/互联网主题最直接的港股映射。",
        direction_note="Yahoo 无日线历史，由 tushare index_global 供数。",
        related=["^HSI", "^HSCE", "BABA", "JD"],
    ),
    "^HSCE": dict(
        name_cn="恒生中国企业指数",
        name_en="Hang Seng China Enterprises Index",
        category="hk_asia",
        exchange="HKEX",
        description="在港上市的中国内地企业（H 股/红筹）基准。",
        a_share_link="H 股相对 A 股的折溢价与风格参考。",
        related=["^HSI", "HSTECH.HK", "FXI"],
    ),
    "^KS11": dict(
        name_cn="韩国 KOSPI",
        name_en="KOSPI Composite",
        category="hk_asia",
        exchange="KRX",
        description="韩国综合股价指数，半导体/电子/汽车权重高。",
        a_share_link="全球半导体周期的亚洲读数 → A 股半导体。",
        related=["EWY", "^TWII", "^SOX"],
    ),
    "^TWII": dict(
        name_cn="台湾加权指数",
        name_en="TAIEX",
        category="hk_asia",
        exchange="TWSE",
        description="台湾加权股价指数，台积电权重极高，是全球半导体周期的直接读数。",
        a_share_link="台积电/半导体链 → A 股半导体/算力。",
        related=["TSM", "^SOX", "^KS11"],
    ),
    "000001.SS": dict(
        name_cn="上证综指",
        name_en="SSE Composite",
        category="a_share_index",
        exchange="SSE",
        description="上海证券交易所全部上市股票的综合指数，A 股基准。",
        a_share_link="本市场基准，不是隔夜品种。",
        related=["^HSI", "FXI"],
    ),
    "FXI": dict(
        name_cn="中国大盘股 ETF",
        name_en="iShares China Large-Cap ETF",
        category="china_concept",
        exchange="NYSE Arca",
        description="在美上市的中国大盘股 ETF，重仓互联网/金融/消费。",
        a_share_link="中概股 → 港股互联网 → A 股相关主题的情绪传导。",
        related=["^HSI", "BABA", "JD", "PDD"],
    ),
    "EWJ": dict(
        name_cn="日本 ETF",
        name_en="iShares MSCI Japan ETF",
        category="country_etf",
        exchange="NYSE Arca",
        description="跟踪 MSCI 日本指数，覆盖日本大中盘股。",
        a_share_link="日本市场的美元计价代理；与 ^N225 同步。",
        related=["^N225"],
    ),
    "EWG": dict(
        name_cn="德国 ETF",
        name_en="iShares MSCI Germany ETF",
        category="country_etf",
        exchange="NYSE Arca",
        description="跟踪 MSCI 德国指数，出口/工业/汽车权重高。",
        a_share_link="欧洲需求/制造业景气的读数；对 A 股出口链有背景意义。",
        related=[],
    ),
    "EWY": dict(
        name_cn="韩国 ETF",
        name_en="iShares MSCI South Korea ETF",
        category="country_etf",
        exchange="NYSE Arca",
        description="跟踪 MSCI 韩国指数，半导体/电子权重高。",
        a_share_link="韩国半导体/出口链 → A 股半导体。",
        related=["^KS11"],
    ),

    # ------------------------------------------------------------------
    # Commodities
    # ------------------------------------------------------------------
    "GC=F": dict(
        name_cn="黄金期货",
        name_en="Gold Futures",
        category="commodity",
        exchange="COMEX",
        unit="美元/盎司",
        description="COMEX 黄金主力期货，避险/实际利率/美元的反向温度计。",
        a_share_link="黄金 → A 股黄金股/避险；实际利率下行时相对受益。",
        related=["SI=F", "DX-Y.NYB", "^TNX"],
    ),
    "SI=F": dict(
        name_cn="白银期货",
        name_en="Silver Futures",
        category="commodity",
        exchange="COMEX",
        unit="美元/盎司",
        description="COMEX 白银主力期货，兼具贵金属与工业属性。",
        a_share_link="白银 → A 股贵金属/光伏银浆。",
        related=["GC=F", "HG=F"],
    ),
    "HG=F": dict(
        name_cn="铜期货",
        name_en="Copper Futures",
        category="commodity",
        exchange="COMEX",
        unit="美元/磅",
        description="COMEX 铜主力期货，全球制造业/电气化需求的周期读数。",
        a_share_link="铜 → A 股有色/电缆/新能源。",
        related=["ALI=F", "CL=F"],
    ),
    "ALI=F": dict(
        name_cn="铝期货",
        name_en="Aluminum Futures",
        category="commodity",
        exchange="COMEX",
        unit="美元/吨",
        description="COMEX 铝主力期货，工业金属/能源成本的读数。",
        a_share_link="铝 → A 股有色/铝加工/新能源。",
        related=["HG=F"],
    ),
    "CL=F": dict(
        name_cn="WTI 原油期货",
        name_en="WTI Crude Oil Futures",
        category="commodity",
        exchange="NYMEX",
        unit="美元/桶",
        description="NYMEX WTI 原油主力期货，能源/通胀/地缘的核心读数。",
        a_share_link="原油 → A 股石油石化/油服/航空（成本端）。",
        related=["BZ=F", "XLE"],
    ),
    "BZ=F": dict(
        name_cn="布伦特原油期货",
        name_en="Brent Crude Oil Futures",
        category="commodity",
        exchange="ICE",
        unit="美元/桶",
        description="ICE 布伦特原油主力期货，全球原油定价基准。",
        a_share_link="与 WTI 同步；观察全球能源成本。",
        related=["CL=F", "XLE"],
    ),

    # ------------------------------------------------------------------
    # Crypto
    # ------------------------------------------------------------------
    "BTC-USD": dict(
        name_cn="比特币",
        name_en="Bitcoin",
        category="crypto",
        exchange="Crypto",
        value_kind="crypto",
        description="比特币美元价格，全球风险偏好/流动性敏感度高的资产。",
        a_share_link="加密风险偏好 → A 股加密概念/算力；不是直接基本面映射。",
        related=["ETH-USD"],
    ),
    "ETH-USD": dict(
        name_cn="以太坊",
        name_en="Ethereum",
        category="crypto",
        exchange="Crypto",
        value_kind="crypto",
        description="以太坊美元价格，智能合约/加密生态的核心资产。",
        a_share_link="与 BTC 同步观察加密风险偏好。",
        related=["BTC-USD"],
    ),

    # ------------------------------------------------------------------
    # US index futures
    # ------------------------------------------------------------------
    "ES=F": dict(
        name_cn="标普500期货",
        name_en="E-mini S&P 500 Futures",
        category="us_futures",
        exchange="CME",
        description="CME 标普500 期货主力合约，美股盘前/盘后与隔夜的方向读数。",
        a_share_link="期货领先现货；隔夜方向可作 A 股开盘风险偏好的参考。",
        related=["^GSPC", "SPY", "NQ=F"],
    ),
    "NQ=F": dict(
        name_cn="纳指100期货",
        name_en="E-mini Nasdaq-100 Futures",
        category="us_futures",
        exchange="CME",
        description="CME 纳斯达克100 期货主力合约，科技/成长股的隔夜风向标。",
        a_share_link="A 股科技成长板块的隔夜锚点之一。",
        related=["^IXIC", "QQQ", "ES=F"],
    ),
    "YM=F": dict(
        name_cn="道指期货",
        name_en="E-mini Dow Futures",
        category="us_futures",
        exchange="CME",
        description="CME 道指期货主力合约，蓝筹/价值风格的隔夜读数。",
        a_share_link="观察美股价值/蓝筹风格。",
        related=["^DJI", "ES=F"],
    ),
    "RTY=F": dict(
        name_cn="罗素2000期货",
        name_en="E-mini Russell 2000 Futures",
        category="us_futures",
        exchange="CME",
        description="CME 罗素2000 期货主力合约，小盘/风险偏好的隔夜读数。",
        a_share_link="小盘/成长风险偏好的参考。",
        related=["^RUT", "NQ=F"],
    ),

    # ------------------------------------------------------------------
    # Tech giants
    # ------------------------------------------------------------------
    "NVDA": dict(
        name_cn="英伟达",
        name_en="NVIDIA",
        category="tech_giant",
        exchange="NASDAQ",
        description="GPU/AI 算力龙头，数据中心与游戏 GPU 的核心供应商。",
        a_share_link="AI/算力链最直接的隔夜锚点；与 ^SOX/TSM 交叉验证。",
        related=["AMD", "TSM", "^SOX", "SMH"],
    ),
    "AMD": dict(
        name_cn="超威半导体",
        name_en="Advanced Micro Devices",
        category="tech_giant",
        exchange="NASDAQ",
        description="CPU/GPU 厂商，数据中心与客户端处理器。",
        a_share_link="半导体/算力链的隔夜参考。",
        related=["NVDA", "^SOX"],
    ),
    "AAPL": dict(
        name_cn="苹果",
        name_en="Apple",
        category="tech_giant",
        exchange="NASDAQ",
        description="消费电子龙头，iPhone/Mac/服务生态。",
        a_share_link="A 股苹果链/消费电子。",
        related=["MSFT", "QQQ"],
    ),
    "MSFT": dict(
        name_cn="微软",
        name_en="Microsoft",
        category="tech_giant",
        exchange="NASDAQ",
        description="企业软件/云计算/OpenAI 合作方，Azure 是核心云平台。",
        a_share_link="A 股软件/云计算/AI 应用。",
        related=["ORCL", "NOW", "CRM"],
    ),
    "TSLA": dict(
        name_cn="特斯拉",
        name_en="Tesla",
        category="tech_giant",
        exchange="NASDAQ",
        description="电动车/储能/自动驾驶龙头。",
        a_share_link="A 股新能源车/锂电/汽车零部件。",
        related=["NIO", "AMD"],
    ),
    "GOOG": dict(
        name_cn="谷歌",
        name_en="Alphabet",
        category="tech_giant",
        exchange="NASDAQ",
        description="搜索/广告/云/Gemini 模型。",
        a_share_link="A 股 AI 应用/广告/云计算。",
        related=["META", "MSFT"],
    ),
    "META": dict(
        name_cn="Meta",
        name_en="Meta Platforms",
        category="tech_giant",
        exchange="NASDAQ",
        description="社交广告/Reels/AI 基础设施。",
        a_share_link="A 股 AI 应用/广告/消费电子。",
        related=["GOOG", "NVDA"],
    ),
    "AMZN": dict(
        name_cn="亚马逊",
        name_en="Amazon",
        category="tech_giant",
        exchange="NASDAQ",
        description="电商/AWS 云计算龙头。",
        a_share_link="A 股云计算/跨境电商。",
        related=["MSFT", "BABA"],
    ),
    "INTC": dict(
        name_cn="英特尔",
        name_en="Intel",
        category="tech_giant",
        exchange="NASDAQ",
        description="CPU/晶圆代工，传统半导体巨头。",
        a_share_link="半导体周期的参考；注意其基本面与 A 股链的差异。",
        related=["AMD", "^SOX"],
    ),
    "ANT": dict(
        name_cn="Anthropic",
        name_en="Anthropic",
        category="tech_giant",
        exchange="NASDAQ",
        description="AI 模型公司（Claude），2026-11-19 在纳斯达克上市。",
        a_share_link="AI 情绪温度计；样本短、波动大，只读方向与是否背离大盘，需与 AIQ/CHAT/semis 交叉验证。",
        direction_note="2026-11-19 上市，样本短，只作情绪温度计。",
        related=["AIQ", "CHAT", "NVDA", "^SOX"],
    ),

    # ------------------------------------------------------------------
    # Semiconductor leaders
    # ------------------------------------------------------------------
    "TSM": dict(
        name_cn="台积电 ADR",
        name_en="Taiwan Semiconductor",
        category="semis",
        exchange="NYSE",
        description="全球最大晶圆代工厂，先进制程/CoWoS 产能是 AI 算力的瓶颈。",
        a_share_link="A 股半导体设备/材料/先进封装的隔夜锚点。",
        related=["^SOX", "NVDA", "^TWII"],
    ),
    "ASML": dict(
        name_cn="阿斯麦",
        name_en="ASML Holding",
        category="semis",
        exchange="NASDAQ",
        description="光刻机龙头，EUV 设备垄断者。",
        a_share_link="A 股半导体设备/光刻胶/材料。",
        related=["TSM", "^SOX", "MU"],
    ),
    "MU": dict(
        name_cn="美光",
        name_en="Micron Technology",
        category="semis",
        exchange="NASDAQ",
        description="DRAM/NAND 存储芯片龙头，存储周期读数。",
        a_share_link="A 股存储/半导体周期。",
        related=["^SOX", "SMH"],
    ),
    "AVGO": dict(
        name_cn="博通",
        name_en="Broadcom",
        category="semis",
        exchange="NASDAQ",
        description="网络芯片/定制 ASIC/基础软件（VMware）。",
        a_share_link="A 股 ASIC/网络设备/算力。",
        related=["NVDA", "^SOX"],
    ),
    "ARM": dict(
        name_cn="Arm",
        name_en="Arm Holdings",
        category="semis",
        exchange="NASDAQ",
        description="CPU IP 授权龙头，移动/数据中心架构。",
        a_share_link="A 股 IP/芯片设计/算力。",
        related=["NVDA", "AMD"],
    ),

    # ------------------------------------------------------------------
    # AI theme ETFs
    # ------------------------------------------------------------------
    "AIQ": dict(
        name_cn="AI主题ETF",
        name_en="Global X Artificial Intelligence & Technology ETF",
        category="ai_theme",
        exchange="NASDAQ",
        description="宽口径 AI 主题 ETF，持仓与 QQQ/科技巨头高度重叠。",
        a_share_link="AI 主题情绪背景，不作单独信号。",
        related=["QQQ", "CHAT", "ANT"],
    ),
    "CHAT": dict(
        name_cn="生成式AI ETF",
        name_en="Roundhill Generative AI & Technology ETF",
        category="ai_theme",
        exchange="NYSE Arca",
        description="生成式 AI 主题 ETF，覆盖模型/算力/应用。",
        a_share_link="生成式 AI 情绪背景。",
        related=["AIQ", "ANT", "NVDA"],
    ),
    "BOTZ": dict(
        name_cn="机器人与AI ETF",
        name_en="Global X Robotics & Artificial Intelligence ETF",
        category="ai_theme",
        exchange="NASDAQ",
        description="机器人/自动化主题 ETF，工业机器人权重高。",
        a_share_link="A 股机器人/工业自动化。",
        related=["AIQ", "XLI"],
    ),
    "ARKW": dict(
        name_cn="颠覆性科技 ETF",
        name_en="ARK Next Generation Internet ETF",
        category="ai_theme",
        exchange="NYSE Arca",
        description="主动管理型 ETF，覆盖 AI/区块链/云计算等颠覆性科技。",
        a_share_link="全球成长/创新风险偏好的温度计。",
        related=["ARKK", "QQQ"],
    ),

    # ------------------------------------------------------------------
    # Enterprise software
    # ------------------------------------------------------------------
    "ORCL": dict(
        name_cn="Oracle",
        name_en="Oracle",
        category="enterprise_software",
        exchange="NYSE",
        description="数据库/云基础设施（OCI），AI 数据中心需求受益。",
        a_share_link="A 股数据库/云计算/算力租赁。",
        related=["MSFT", "NOW", "SNOW"],
    ),
    "CRM": dict(
        name_cn="Salesforce",
        name_en="Salesforce",
        category="enterprise_software",
        exchange="NYSE",
        description="SaaS CRM 龙头，企业软件需求读数。",
        a_share_link="A 股 SaaS/企业软件。",
        related=["NOW", "ORCL"],
    ),
    "PLTR": dict(
        name_cn="Palantir",
        name_en="Palantir Technologies",
        category="enterprise_software",
        exchange="NASDAQ",
        description="数据决策/政府与商业 AI 平台。",
        a_share_link="A 股数据要素/军工信息化/AI 应用。",
        related=["SNOW", "CRM"],
    ),
    "NOW": dict(
        name_cn="ServiceNow",
        name_en="ServiceNow",
        category="enterprise_software",
        exchange="NYSE",
        description="企业工作流/IT 服务管理 SaaS。",
        a_share_link="A 股企业软件/IT 服务。",
        related=["CRM", "ORCL"],
    ),
    "SNOW": dict(
        name_cn="Snowflake",
        name_en="Snowflake",
        category="enterprise_software",
        exchange="NYSE",
        description="数据云/数据仓库平台。",
        a_share_link="A 股数据要素/数据云。",
        related=["PLTR", "ORCL"],
    ),

    # ------------------------------------------------------------------
    # China concepts
    # ------------------------------------------------------------------
    "BABA": dict(
        name_cn="阿里巴巴",
        name_en="Alibaba",
        category="china_concept",
        exchange="NYSE",
        description="中国电商/云计算龙头（ADR）。",
        a_share_link="中概互联网 → 港股/A 股互联网与消费。",
        related=["PDD", "JD", "FXI"],
    ),
    "PDD": dict(
        name_cn="拼多多",
        name_en="PDD Holdings",
        category="china_concept",
        exchange="NASDAQ",
        description="中国电商平台（Temu 母公司）。",
        a_share_link="中概电商/出海链。",
        related=["BABA", "JD"],
    ),
    "JD": dict(
        name_cn="京东",
        name_en="JD.com",
        category="china_concept",
        exchange="NASDAQ",
        description="中国自营电商/物流。",
        a_share_link="中概电商/物流。",
        related=["BABA", "PDD"],
    ),
    "NIO": dict(
        name_cn="蔚来",
        name_en="NIO",
        category="china_concept",
        exchange="NYSE",
        description="中国电动车/换电。",
        a_share_link="A 股新能源车/换电。",
        related=["TSLA", "BABA"],
    ),
    "2823.HK": dict(
        name_cn="安硕A50中国",
        name_en="iShares A50 China (HK)",
        category="china_concept",
        exchange="HKEX",
        currency="HKD",
        unit="港元",
        description="香港上市的 A50 中国 ETF，跟踪富时中国 A50。",
        a_share_link="外资对 A 股大盘的敞口/情绪。",
        related=["FXI", "^HSI"],
    ),
    "PGJ": dict(
        name_cn="金龙中国ETF",
        name_en="Invesco Golden Dragon China ETF",
        category="china_concept",
        exchange="NASDAQ",
        description="在美上市中概股 ETF。",
        a_share_link="中概股整体情绪。",
        related=["FXI", "BABA", "PDD"],
    ),
}


def _normalise(symbol: str, raw: Dict[str, Any]) -> Dict[str, Any]:
    category = raw.get("category", "other")
    exchange = raw.get("exchange", "")
    return {
        "symbol": symbol,
        "name_cn": raw["name_cn"],
        "name_en": raw.get("name_en") or raw["name_cn"],
        "category": category,
        "category_label": CATEGORY_LABELS.get(category, "其他"),
        "exchange": exchange,
        "currency": raw.get("currency") or _CURRENCY_BY_EXCHANGE.get(exchange, ""),
        "session": raw.get("session") or _SESSION_BY_EXCHANGE.get(exchange, ""),
        "description": raw["description"],
        "a_share_link": raw.get("a_share_link") or _A_SHARE_LINK_BY_CATEGORY.get(category, ""),
        "direction_note": raw.get("direction_note", ""),
        "related": list(raw.get("related") or []),
        "value_kind": raw.get("value_kind", "price"),
        "unit": raw.get("unit", _UNIT_BY_CATEGORY.get(category, "")),
        "data_source": raw.get("data_source", "Yahoo Finance"),
    }


GLOBAL_SYMBOLS: Dict[str, Dict[str, Any]] = {
    symbol: _normalise(symbol, raw) for symbol, raw in _RAW_SYMBOLS.items()
}


def get_symbol_meta(symbol: str) -> Dict[str, Any]:
    """Return a copy of the metadata for ``symbol``.

    Unknown symbols get a minimal fallback so the chart still works when a
    new symbol is added to the sync before its metadata lands here.
    """
    meta = GLOBAL_SYMBOLS.get(symbol)
    if meta is not None:
        return dict(meta)
    return {
        "symbol": symbol,
        "name_cn": symbol,
        "name_en": symbol,
        "category": "other",
        "category_label": CATEGORY_LABELS["other"],
        "exchange": "",
        "currency": "",
        "session": "",
        "description": "暂无该品种的详细介绍。",
        "a_share_link": "",
        "direction_note": "",
        "related": [],
        "value_kind": "price",
        "unit": "",
        "data_source": "",
    }


def get_related_meta(symbol: str) -> List[Dict[str, str]]:
    """Expand ``related`` symbols into ``{symbol, name_cn}`` entries."""
    meta = GLOBAL_SYMBOLS.get(symbol) or {}
    out: List[Dict[str, str]] = []
    for rel in meta.get("related") or []:
        if rel == symbol:
            continue
        rel_meta = GLOBAL_SYMBOLS.get(rel)
        out.append({"symbol": rel, "name_cn": (rel_meta or {}).get("name_cn", rel)})
    return out


def all_symbols() -> List[str]:
    """Sorted list of symbols with metadata (handy for tests / tooling)."""
    return sorted(GLOBAL_SYMBOLS)
