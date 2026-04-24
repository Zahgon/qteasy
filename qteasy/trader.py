# coding=utf-8
# ======================================
# File:     trader.py
# Author:   Jackie PENG
# Contact:  jackie.pengzhao@gmail.com
# Created:  2023-04-08
# Desc:
#   class Trader for trader to
# schedule trading tasks according to trade
# calendars and strategy rules, generate
# trading orders and submit to class Broker
# ======================================

import logging
import os
import sys
import time
from datetime import date, datetime

import numpy as np
import pandas as pd

from typing import Union, Optional, Any
from queue import Queue

from rich.text import Text

from .database import DataSource
from .history import check_and_prepare_live_trade_data
from .qt_operator import Operator
from .broker import Broker
from .data_channels import fetch_real_time_klines

from .trade_recording import (
    get_account,
    get_account_position_details,
    get_account_positions,
    get_account_cash_availabilities,
    query_trade_orders,
    record_trade_order,
    get_or_create_position,
    read_trade_order,
)

from .trade_io import validate_trade_order
from .risk import AccountSnapshot, OrderIntent, RiskDecision, RiskManager
from .live_config import LiveTradeConfig, apply_live_trade_config_to_trader

from .trading_util import (
    cancel_order,
    create_daily_task_schedule,
    get_position_by_id,
    get_symbol_names,
    process_account_delivery,
    parse_live_trade_signal,
    process_trade_result,
    submit_order,
    deliver_trade_result,
    calculate_cost_change,
    break_point_file_path_name,
    sys_log_file_path_name,
    trade_log_file_path_name,
    append_live_trade_risk_log_line,
)

from .utilfuncs import (
    TIME_FREQ_LEVELS,
    adjust_string_length,
    parse_freq_string,
    str_to_list,
    get_current_timezone_datetime,
)

ASSET_UNIT_TO_TABLE = {
    # 股票
    ('E', 'h'):     'stock_hourly',
    ('E', '30min'): 'stock_30min',
    ('E', '15min'): 'stock_15min',
    ('E', '5min'):  'stock_5min',
    ('E', '1min'):  'stock_1min',
    ('E', 'min'):   'stock_1min',
    # 基金
    ('FD', 'h'):     'fund_hourly',
    ('FD', '30min'): 'fund_30min',
    ('FD', '15min'): 'fund_15min',
    ('FD', '5min'):  'fund_5min',
    ('FD', '1min'):  'fund_1min',
    ('FD', 'min'):   'fund_1min',
    # 指数
    ('IDX', 'h'):     'index_hourly',
    ('IDX', '30min'): 'index_30min',
    ('IDX', '15min'): 'index_15min',
    ('IDX', '5min'):  'index_5min',
    ('IDX', '1min'):  'index_1min',
    ('IDX', 'min'):   'index_1min',
    # 期货
    ('FT', 'h'):     'future_hourly',
    ('FT', '30min'): 'future_30min',
    ('FT', '15min'): 'future_15min',
    ('FT', '5min'):  'future_5min',
    ('FT', '1min'):  'future_1min',
    ('FT', 'min'):   'future_1min',
}


def _resolve_tables_for_refresh(asset_type_str: Union[str, list[str], tuple[str, ...]],
                                unit: str) -> list[str]:
    """根据资产类型与频率解析实时刷新目标数据表列表。"""

    if not isinstance(unit, str):
        raise KeyError(f'Invalid unit type: {type(unit)}. unit must be str.')
    normalized_unit = unit.strip().lower()
    if not normalized_unit:
        raise KeyError('Invalid unit: empty string.')

    if isinstance(asset_type_str, str):
        atypes = str_to_list(asset_type_str)
    elif isinstance(asset_type_str, (list, tuple)):
        atypes = [str(item).strip() for item in asset_type_str if str(item).strip()]
    else:
        raise KeyError(
            f'Invalid asset_type type: {type(asset_type_str)}. '
            f'asset_type must be str/list/tuple.'
        )
    if not atypes:
        raise KeyError('Invalid asset_type: empty value.')

    tables: list[str] = []
    for atype in atypes:
        normalized_asset_type = atype.upper()
        key = (normalized_asset_type, normalized_unit)
        if key not in ASSET_UNIT_TO_TABLE:
            raise KeyError(
                f'Unsupported refresh table mapping for asset_type={normalized_asset_type}, '
                f'unit={normalized_unit}.'
            )
        table_name = ASSET_UNIT_TO_TABLE[key]
        if table_name not in tables:
            tables.append(table_name)
    return tables


def run_sync_task(task_func, *args) -> None:
    """ 以同步方式执行任务

    Parameters
    ----------
    task_func: func
        任务名称
    *args: tuple
        任务参数
    """

    if args:
        task_func(*args)
    else:
        task_func()


def run_async_task(task_func, *args) -> None:
    """ 以异步方式执行任务

    Parameters
    ----------
    task_func: func
        任务名称
    *args: tuple
        任务参数
    """
    from threading import Thread
    if args:
        t = Thread(target=task_func, args=args, daemon=True)
    else:
        t = Thread(target=task_func, daemon=True)
    t.start()


class Trader(object):
    """ Trader是交易系统的核心，它负责调度交易任务，根据交易日历和策略规则生成交易订单并提交给Broker

    Trader的核心包括：
        一个task_daily_scheduler，它每天生成一个task列表和计划时间，在计划时间将任务加入task队列，任何需要
            执行的任务都需要被添加到队列中才会执行，执行完成后从队列中删除。
            Trader的main loop定期检查task_queue中的任务，如果有任务到达，就执行任务，否则等待下一个任务到达。
            如果在交易日中，Trader会定时将task_daily_agenda中的任务添加到task_queue中。
            如果不是交易日，Trader会打印当前状态，并等待下一个交易日。
        一个task_runner, 启动一个新的线程，运行指定的任务，等待任务返回结果

    Attributes:
    -----------
    account_id: int
        账户ID
    broker: Broker
        交易所对象，接受交易订单并返回交易结果
    task_queue: list of tuples
        任务队列，每个任务是一个tuple，包含任务的执行时间和任务的名称
    task_daily_schedule: list of tuples
        每天的任务日程，每个任务是一个tuple，包含任务的执行时间和任务的名称
    operator: Operator
        交易员对象，包含所有的交易策略，管理交易策略，控制策略的运行方式和合并方式
    config: dict
        交易系统的配置信息
    is_market_open: bool
        交易所是否开市
    is_trade_day: bool
        当前日期是否是交易日
    status: str
        交易系统的状态，包括'running', 'sleeping', 'paused', 'stopped'

    Methods
    -------
    run() -> None
        交易系统的main loop
    add_task(task) -> None
        添加任务到任务队列
    _run_task(task) -> None
        执行任务
    """

    trade_log_file_headers = [
        'datetime',  # 0, 交易或变动发生时间
        'reason',  # 1, 交易或变动的原因: order / delivery / manual
        'order_id',  # 2, 如果是订单交易导致变动，记录订单ID
        'position_id',  # 3, 交易或变动发生的持仓ID
        'symbol',  # 4, 股票代码
        'name',  # 5, 股票名称
        'position_type',  # 6, 交易或变动发生的持仓类型，long / short
        'direction',  # 7, 交易方向，buy / sell
        'trade_qty',  # 8, 交易数量
        'price',  # 9, 成交价格
        'trade_cost',  # 10, 交易费用
        'qty_change',  # 11, 持仓变动数量
        'qty',  # 12, 变动后的持仓数量
        'available_qty_change',  # 13, 可用持仓变动数量
        'available_qty',  # 14, 变动后的可用持仓数量
        'cost_change',  # 15, 持仓成本变动
        'holding_cost',  # 16, 变动后的持仓成本
        'cash_change',  # 17, 现金变动
        'cash',  # 18, 变动后的现金
        'available_cash_change',  # 19, 可用现金变动
        'available_cash',  # 20, 变动后的可用现金
    ]

    def __init__(self,
                 operator: Operator,
                 account_id: int,
                 broker: Broker,
                 datasource: DataSource,
                 asset_pool: Union[str, list],
                 asset_type: str = 'E',
                 time_zone: str = 'local',
                 exchange: str = 'SSE',
                 market_open_time_am: str = '09:30:00',
                 market_close_time_am: str = '11:30:00',
                 market_open_time_pm: str = '13:00:00',
                 market_close_time_pm: str = '15:00:00',
                 live_price_channel: str = 'tushare',
                 live_price_freq: str = '1min',
                 live_data_batch_size: int = 0,
                 live_data_batch_interval: int = 0,
                 live_data_channel: str = 'tushare',
                 watched_price_refresh_interval: int = 5,
                 benchmark_asset: str = '000300.SH',
                 live_sys_logger: logging.Logger = None,
                 cost_params: np.ndarray = None,
                 pt_buy_threshold: float = 0.,
                 pt_sell_threshold: float = 0.,
                 allow_sell_short: bool = False,
                 trade_batch_size: float = 0.01,
                 sell_batch_size: float = 0.01,
                 long_position_limit: float = 1.0,
                 short_position_limit: float = -1.0,
                 stock_delivery_period: int = 1,
                 cash_delivery_period: int = 0,
                 submit_sell_before_buy: bool = True,
                 open_close_timing_offset: int = 1,
                 daily_refill_tables: str = '',
                 weekly_refill_tables: str = '',
                 monthly_refill_tables: str = '',
                 debug=False,
                 risk_manager: Optional[RiskManager] = None,
                 live_config: Optional[LiveTradeConfig] = None):
        """ 初始化Trader

        Parameters
        ----------
        account_id: int
            账户ID
        operator: Operator
            交易员对象，包含所有的交易策略，管理交易策略，控制策略的运行方式和合并方式
        broker: Broker
            交易所对象，接受交易订单并返回交易结果
        datasource: DataSource
            数据源对象，从数据源获取数据
        submit_sell_before_buy: bool, default True
            为 True 时，在同一批解析出的订单中先提交卖出委托再提交买入委托。
        debug: bool, default False
            是否打印debug信息
        risk_manager : RiskManager or None, optional
            本地风控管理器；为 ``None`` 时不做 ``submit_trade_order`` 前置拦截（与历史行为一致）。
        live_config : LiveTradeConfig or None, optional
            已校验的实盘配置快照；非 ``None`` 时在 kwargs 初始化完成后覆盖与 live 相关的 ``Trader`` 属性。
        """
        err = None
        if not isinstance(account_id, int):
            err = TypeError(f'account_id must be int, got {type(account_id)} instead')
        elif not isinstance(operator, Operator):
            err = TypeError(f'operator must be Operator, got {type(operator)} instead')
        elif not isinstance(broker, Broker):
            err = TypeError(f'broker must be Broker, got {type(broker)} instead')
        elif not isinstance(datasource, DataSource):
            err = TypeError(f'datasource must be DataSource, got {type(datasource)} instead')

        if err:
            raise err

        self.account_id = account_id
        self._broker = broker
        self._operator = operator

        self.debug = debug
        self.force_current_date = None  # 用于测试，强制当前日期

        self._datasource = datasource
        if isinstance(asset_pool, str):
            asset_pool = str_to_list(asset_pool)
        self._asset_pool = asset_pool
        self._asset_type = asset_type

        self.task_queue = Queue()
        self.message_queue = Queue()

        self.task_daily_schedule = []
        self.time_zone = time_zone
        self.init_datetime = self.get_current_tz_datetime().strftime("%Y-%m-%d %H:%M:%S")

        self.is_market_open = False
        self._status = 'stopped'
        self._prev_status = None

        # ---------------- trade market related -----------------
        self.exchange = exchange
        self.cost_params = cost_params
        self.pt_buy_threshold = pt_buy_threshold
        self.pt_sell_threshold = pt_sell_threshold
        self.allow_sell_short = allow_sell_short
        self.trade_batch_size = trade_batch_size
        self.sell_batch_size = sell_batch_size
        self.long_position_limit = long_position_limit
        self.short_position_limit = short_position_limit
        self.stock_delivery_period = stock_delivery_period
        self.cash_delivery_period = cash_delivery_period
        self.submit_sell_before_buy = submit_sell_before_buy

        self.market_open_time_am = market_open_time_am
        self.market_close_time_am = market_close_time_am
        self.market_open_time_pm = market_open_time_pm
        self.market_close_time_pm = market_close_time_pm

        self.open_close_timing_offset = open_close_timing_offset
        self.daily_refill_tables = daily_refill_tables
        self.weekly_refill_tables = weekly_refill_tables
        self.monthly_refill_tables = monthly_refill_tables

        # ---------------- live price related -----------------
        self.live_price = None  # 用于存储本交易日最新的实时价格，用于跟踪最新价格、计算市值盈亏等
        self.live_price_channel = live_price_channel
        self.live_price_freq = live_price_freq
        self.live_data_batch_size = live_data_batch_size
        self.live_data_batch_interval = live_data_batch_interval
        self.live_data_channel = live_data_channel
        self.watched_price_refresh_interval = watched_price_refresh_interval
        self.watched_prices = None  # 用于存储被监视的股票的最新价格，用于监视价格变动
        if isinstance(benchmark_asset, str):
            benchmark_list = str_to_list(benchmark_asset)
        elif isinstance(benchmark_asset, list):
            benchmark_list = benchmark_asset[:]
        else:
            err = TypeError(f'benchmark_asset must be str or list, got {type(benchmark_asset)} instead')
            raise err
        self.benchmark = benchmark_asset
        self.watch_list = benchmark_list + self._asset_pool

        self.live_sys_logger = live_sys_logger

        self.account = get_account(self.account_id, data_source=self._datasource)
        self.risk_manager = risk_manager
        self._last_risk_decision: Optional[RiskDecision] = None

        if live_config is not None:
            apply_live_trade_config_to_trader(self, live_config)

    # ================== properties ==================
    @property
    def status(self) -> str:
        pass

    @status.setter
    def status(self, value) -> None:
        pass

    @property
    def prev_status(self) -> str:
        pass

    @property
    def last_risk_decision(self) -> Optional[RiskDecision]:
        """返回最近一次 ``submit_trade_order`` 的风控决策。"""
        pass

    def _get_next_scheduled_task_and_countdown(self, current_time=None):
        """ 计算 task_daily_schedule 中下一个未到点任务及距其的秒数，供 next_task、count_down_to_next_task 使用。

        Parameters
        ----------
        current_time : datetime.time, optional
            当前时间；为 None 时使用 get_current_tz_datetime().time()。便于单测传入固定时间。

        Returns
        -------
        tuple
            (next_task, count_down_seconds)
            - next_task: 下一个满足 task_time > current_time 且距离最近的任务元组 (time_str, task_name, *opt)，无则 None
            - count_down_seconds: 到该任务时间的秒数；无下一个任务时为到当日 23:59:59 的秒数（至少为 1）
        """
        pass

    @property
    def next_task(self):
        """ 下一个计划执行的任务：task_daily_schedule 中第一个 task_time > 当前时间的任务元组，无则 None。"""
        pass

    @property
    def count_down_to_next_task(self):
        """ 到下一个计划任务的倒计时秒数；无下一任务时为到当日 23:59:59 的秒数（至少 1）。"""
        pass

    @property
    def operator(self) -> Operator:
        pass

    @property
    def broker(self) -> Broker:
        pass

    @property
    def asset_pool(self) -> list:
        """ 账户的资产池，一个list，包含所有允许投资的股票代码 """
        pass

    @property
    def asset_type(self) -> str:
        """ 账户的资产类型，一个str，包含所有允许投资的资产类型 """
        pass

    @property
    def account_cash(self) -> tuple:
        """ 账户的现金, 包括持有现金和可用现金和总投资金额

        Returns
        -------
        cash_availabilities: tuple
            (cash_amount: float, 账户的可用资金
             available_cash: float, 账户的资金总额
             total_invest: float, 账户的总投资额
            )
        """
        pass

    @property
    def account_positions(self) -> pd.DataFrame:
        """ 账户的持仓，一个tuple,包含两个ndarray，包括每种股票的持有数量和可用数量

        Returns
        -------
        positions: DataFrame, columns=['symbol', 'qty', 'available_qty'， 'cost']
            account持仓的symbol，qty, available_qty和cost, symbol与shares的顺序一致
        """
        pass

    @property
    def non_zero_positions(self) -> pd.DataFrame:
        """ 账户当前的持仓，一个tuple，当前持有非零的股票仓位symbol，持有数量和可用数量 """
        pass

    @property
    def account_position_info(self) -> pd.DataFrame:
        """ 账户当前的持仓，一个DataFrame，当前持有的股票仓位symbol，名称，持有数量、可用数量，以及当前价格、成本和市值

        Returns
        -------
        positions: DataFrame, columns=['symbol', 'name', 'qty', 'available_qty', 'cost',
                                       'current_price', 'market_value', 'profit', 'profit_ratio']
            账户当前的持仓，一个DataFrame
        """
        pass

    @property
    def datasource(self) -> DataSource:
        pass

    @property
    def config(self) -> dict:
        """ create trader related config properties, not the complete
        QT_CONFIG to prevent from changing qt config in trader"""
        pass

    def _update_config(self, key, value) -> None:
        """ 更新交易系统的配置信息

        该方法根据给定的配置项名称，将值直接写入 Trader 的对应属性中。
        假定 key 和 value 均已完成参数校验。
        """
        pass

    @property
    def trade_log_file_is_valid(self) -> bool:
        """ 返回交易记录文件是否存在

        同时检查交易记录文件格式是否正确，header内容是否与self.trade_log_file_header一致
        """
        pass

    @property
    def sys_log_file_exists(self) -> bool:
        """ 返回系统记录文件是否存在 """
        pass

    @property
    def break_point_file_exists(self) -> bool:
        """ 返回交易设置文件是否存在 """
        pass

    @property
    def is_trade_day(self, current_date=None) -> bool:
        """ 检查当前日期是否是交易日

        Parameters
        ----------
        current_date: datetime.date, optional
            当前日期，默认为None，即当前日期为今天，指定日期用于测试

        Returns
        -------
        None
        """
        pass

    # ================== methods ==================
    def get_current_tz_datetime(self) -> pd.Timestamp:
        """ 根据当前时区获取当前时间，如果指定时区等于当前时区，将当前时区设置为local，返回当前时间
        如果设置了force_current_date, 则返回force_current_date对应的datetime，主要用于测试
        """
        if self.force_current_date is not None:
            return pd.to_datetime(self.force_current_date)

        tz_time = get_current_timezone_datetime(self.time_zone)
        # if tz_time is very close to local time, then set time_zone to local and return local time
        if abs(tz_time - pd.to_datetime('today')) < pd.Timedelta(seconds=1):
            self.time_zone = 'local'
        # else return tz_time
        return tz_time

    def get_config(self, key=None) -> dict:
        """ 返回交易系统的配置信息 如果给出了key，返回一个仅包含key:value的dict，否则返回完整的config字典"""
        if key is not None:
            return {key: self.config.get(key)}
        else:
            return self.config

    def update_config(self, key=None, value=None) -> Optional[dict]:
        """ 更新交易系统的配置信息 """
        pass

    def get_schedule_string(self, rich_form=True) -> str:
        """ 返回当前的任务日程，以DataFrame.to_string()的形式返回

        Parameters
        ----------
        rich_form: bool, default True
            是否返回适合rich.print打印的字符串

        Returns
        -------
        schedule_string: str
            任务日程字符串
        """
        pass

    def register_broker(self, debug=False, **kwargs) -> None:
        """ 注册broker，以便实现登录等处理
        """
        self.broker.register(debug=debug, **kwargs)

    def run(self) -> None:
        """ 交易系统的main loop：

        1，检查task_queue中是否有任务，如果有任务，则提取任务，根据当前status确定是否执行任务，如果可以执行，则执行任务，否则忽略任务
        2，如果当前是交易日，检查当前时间是否在task_daily_agenda中，如果在，则将任务添加到task_queue中
        3，如果当前是交易日，检查broker的result_queue中是否有交易结果，如果有，则添加"process_result"任务到task_queue中
        """

        self._run_task('start')

        market_open_day_loop_interval = 0.05
        market_close_day_loop_interval = 1
        current_date_time = self.get_current_tz_datetime()  # 产生当地时间
        current_date = current_date_time.date()

        # 在try-block中开始主循环，以抓取KeyboardInterrupt
        # TODO: 这里似乎应该重新思考trader和UI的关系，将trader和UI彻底分开：
        #  1，抓取 KeyboardInterrupt 似乎应该是UI的任务，trader应该专注于交易任务
        #  2，trader应该专注于交易任务，UI应该专注于交互任务，两者应该分开
        try:
            while self.status != 'stopped':
                pre_date = current_date
                sleep_interval = market_close_day_loop_interval if not \
                    self.is_trade_day else \
                    market_open_day_loop_interval
                # 检查任务队列，如果有任务，执行任务，否则添加任务到任务队列
                if not self.task_queue.empty():
                    # 如果任务队列不为空，执行任务
                    white_listed_tasks = self.TASK_WHITELIST[self.status]
                    task = self.task_queue.get()
                    if isinstance(task, tuple):
                        self.send_message(f'tuple task: {task} is taken from task queue, task[0]: {task[0]}'
                                          f'task[1]: {task[1]}', debug=True)
                        task_name = task[0]
                        args = task[1]
                    else:
                        task_name = task
                        args = None
                    self.send_message(f'task queue is not empty, taking next task from queue: {task_name}', debug=True)
                    if task_name not in white_listed_tasks:
                        self.send_message(f'task: {task} cannot be executed in current status: {self.status}',
                                          debug=True)
                        self.task_queue.task_done()
                        continue
                    try:
                        if args:
                            self._run_task(task_name, *args)
                        else:
                            self._run_task(task_name)
                    # error handling: (TODO: if there's connection problem, reconnect or hold the trader?)
                    except RuntimeError as e:
                        import traceback
                        self.send_message(f'Runtime Error occurred when executing task: {task_name}, error: {e}')
                        self.send_message(f'Traceback: \n{traceback.format_exc()}', debug=True)
                    except Exception as e:
                        import traceback
                        self.send_message(f'error occurred when executing task: {task_name}, error: {e}')
                        self.send_message(f'Traceback: \n{traceback.format_exc()}', debug=True)
                    self.task_queue.task_done()

                # 如果没有暂停，从任务日程中添加任务到任务队列
                current_date_time = self.get_current_tz_datetime()  # 产生本地时间
                current_time = current_date_time.time()
                current_date = current_date_time.date()
                if self.status != 'paused':
                    self._add_task_from_schedule(current_time)
                # 如果日期变化，检查是否是交易日，如果是交易日，更新日程
                # TODO: move these operations to a task "change_date"
                if current_date != pre_date:
                    self._initialize_schedule(current_time)

                # 检查broker的result_queue中是否有交易结果，如果有，则添加"process_result"任务到task_queue中
                # TODO: 不要在trader中操作broker的所有Queue，而应该调用broker的API来获取交易结果
                if not self.broker.result_queue.empty():
                    result = self.broker.result_queue.get()
                    if self.broker.debug:
                        self.send_message(f'got new result from broker for order {result["order_id"]}, '
                                          f'adding process_result task to queue')
                    self.add_task('process_result', result)
                    self.broker.result_queue.task_done()
                # 检查broker的message_queue中是否有消息，如果有，则处理消息，通常情况将消息添加到消息队列中
                # TODO: 不要在trader中操作broker的message Queue，应该调用broker的API来获取消息
                if not self.broker.broker_messages.empty():
                    message = self.broker.broker_messages.get()
                    self.send_message(message)
                    self.broker.broker_messages.task_done()

                time.sleep(sleep_interval)
            else:
                # process trader when trader is normally stopped
                self.send_message(f'Trader is stopped.\n'
                                  f'{"=" * 20}\n')
        except KeyboardInterrupt:
            self.send_message('KeyboardInterrupt, stopping trader...')
            self._run_task('stop')
        except Exception as e:
            self.send_message(f'error occurred when running trader, error: {e}')
            import traceback
            self.send_message(f'Traceback: \n{traceback.format_exc()}', debug=True)
        return

    def info(self, verbose=False, detail=False, system=False) -> dict:
        """ 返回账户的概览信息，包括账户基本信息，持有现金和持仓信，所有信息打包成一个dict返回，供打印或者显示

        Parameters:
        -----------
        verbose: bool, default False
            是否生成详细信息(账户信息、交易状态信息等), to be deprecated, use detail instead
        detail: bool, default False
            是否生成详细信息(账户持仓、账户现金等)，如否，则只打印账户持仓等基本信息
        system: bool, default False
            是否生成系统信息，如否，则只生成账户信息

        Returns:
        --------
        info_str: dict
            账户的概览信息
        """

        detail = detail or verbose

        if verbose:
            import warnings
            warnings.warn(
                'Argument "verbose" is deprecated and will be removed in qteasy 2.0. Use "detail" instead.',
                FutureWarning,
                stacklevel=2,
            )

        position_info = self.account_position_info
        total_market_value = position_info['market_value'].sum()
        own_cash = self.account_cash[0]
        available_cash = self.account_cash[1]
        total_profit = position_info['profit'].sum()
        total_investment = self.account_cash[2]
        total_value = total_market_value + own_cash
        total_return_of_investment = total_value - total_investment
        total_roi_rate = total_return_of_investment / total_investment
        position_level = total_market_value / total_value
        total_profit_ratio = total_profit / total_market_value

        trader_info_dict = {}

        if system:
            from qteasy import __version__ as qteasy_version
            # System Info
            trader_info_dict['python'] = sys.version
            trader_info_dict['qteasy'] = qteasy_version
            import tushare
            trader_info_dict['tushare'] = tushare.__version__
            try:
                from talib import __version__
            except ImportError:
                __version__ = 'not installed'

            trader_info_dict['ta-lib'] = 'not installed'
            trader_info_dict['Local DataSource'] = self.datasource
            trader_info_dict['System log file path'] = self.get_config("sys_log_file_path")["sys_log_file_path"]
            trader_info_dict['Trade log file path'] = self.get_config("trade_log_file_path")["trade_log_file_path"]

        if detail:
            # Account information
            trader_info_dict['Account ID'] = self.account_id
            trader_info_dict['User Name'] = self.account["user_name"]
            trader_info_dict['Created on'] = self.account["created_time"]
            trader_info_dict['Started on'] = self.init_datetime
            trader_info_dict['Time zone'] = self.get_config("time_zone")["time_zone"]

            # Status and Settings
            trader_info_dict['Trader Stats'] = self.status
            trader_info_dict['Broker Name'] = self.broker.broker_name
            trader_info_dict['Broker Status'] = self.broker.status
            trader_info_dict['Live price update freq'] = \
                self.get_config("live_price_acquire_freq")["live_price_acquire_freq"]
            trader_info_dict['Strategy'] = self.operator.strategies
            trader_info_dict['Run frequency'] = [gp.run_freq for gp in self.operator.groups.values()]
            trader_info_dict['trade batch size'] = self.get_config("trade_batch_size")["trade_batch_size"]
            trader_info_dict['sell batch size'] = self.get_config("sell_batch_size")["sell_batch_size"]
            trader_info_dict['cash delivery period'] = self.get_config("cash_delivery_period")["cash_delivery_period"]
            trader_info_dict['stock delivery period'] = \
                self.get_config("stock_delivery_period")["stock_delivery_period"]
            trader_info_dict['buy_rate'] = float(self.get_config('cost_rate_buy')['cost_rate_buy'])
            trader_info_dict['sell_rate'] = float(self.get_config('cost_rate_sell')['cost_rate_sell'])
            trader_info_dict['buy_min'] = float(self.get_config('cost_min_buy')['cost_min_buy'])
            trader_info_dict['sell_min'] = float(self.get_config('cost_min_sell')['cost_min_sell'])
            trader_info_dict['market_open_am'] = self.get_config("market_open_time_am")["market_open_time_am"]
            trader_info_dict['market_close_pm'] = self.get_config("market_close_time_pm")["market_close_time_pm"]

        # Investment Return
        trader_info_dict['Benchmark'] = self.get_config("benchmark_asset")["benchmark_asset"]
        trader_info_dict['Total Investment'] = total_investment
        trader_info_dict['Total Value'] = total_value
        trader_info_dict['Total ROI'] = total_return_of_investment
        trader_info_dict['Total ROI Rate'] = total_roi_rate

        # Cash and Stock Info
        trader_info_dict['Cash Percent'] = own_cash / total_value
        trader_info_dict['Total Cash'] = own_cash
        trader_info_dict['Available Cash'] = available_cash

        trader_info_dict['Stock Percent'] = position_level
        trader_info_dict['Total Stock Value'] = total_market_value
        trader_info_dict['Total Stock Profit'] = total_profit
        trader_info_dict['Stock Profit Ratio'] = total_profit_ratio
        trader_info_dict['Asset Pool'] = self.asset_pool
        trader_info_dict['Asset Type'] = self.asset_type
        trader_info_dict['Asset in Pool'] = len(self.asset_pool)

        return trader_info_dict

    def trade_results(self, status='filled') -> pd.DataFrame:
        """ 返回账户的交易结果

        Parameters
        ----------
        status: str, default 'filled'
            交易结果的状态，包括'filled', 'cancelled', 'rejected', 'all'

        Returns
        -------
        trade_results: DataFrame
            交易结果
        """
        pass

    def send_message(self, message: (str, Text), debug=False) -> None:
        """ 发送消息到消息队列, 并根据情况对消息进行处理

        在处理消息时，执行下面：
        - 在消息前添加时间、状态等信息，并将消息记录到system log中
        - 如果debug=True，只有self.debug == True时才将消息推送到消息队列
        - 如果debug=False，总是将消息推送到消息队列

        Parameters
        ----------
        message: str, Text
            消息内容
        debug: bool, optional, default: False
            消息是否为debug类型，如果消息为debug类型，但当前不是debug模式时，消息会被阻断，不发送到消息队列
        """

        if self.live_sys_logger is None:
            self.init_system_logger()

        logger_live = self.live_sys_logger
        message_with_prefix = self.add_message_prefix(message, debug=debug)

        # 将添加消息头的消息写入log文件
        if debug:
            logger_live.debug(message_with_prefix)
        else:
            logger_live.info(message_with_prefix)

        # 如果debug 但 not self.debug，不发送消息到消息队列
        if debug and (not self.debug):
            return
        # 其他情况下，发送原始消息到消息队列
        self.message_queue.put(message)

    def add_message_prefix(self, message: str, debug=False) -> str:
        """ 在消息前添加时间、状态等信息

        Parameters
        ----------
        message: str
            消息内容
        debug: bool, optional, default: False
            是否在消息头中添加"<debug>"字样

        Returns
        -------
        message: str
            添加了时间、状态等信息的消息
        """

        time_string = self.get_current_tz_datetime().strftime("%b%d %H:%M:%S")  # 本地时间
        if self.time_zone != 'local':
            tz = f"({self.time_zone.split('/')[-1]})"
        else:
            tz = ''

        # 在message前添加时间、状态等信息
        message = f'<{time_string}{tz}>{self.status}: {message}'

        if debug:
            message = f'<DEBUG>{message}'

        return message

    def add_task(self, task, *args) -> None:
        """ 添加任务到任务队列

        Parameters
        ----------
        task: str
            任务名称
        args: Any
            任务参数
        """
        if not isinstance(task, str):
            err = TypeError('task should be a str')
            raise err

        if args:
            task = (task, args)
        self.send_message(f'adding task: {task}', debug=True)
        self._add_task_to_queue(task)

    def history_orders(self, with_trade_results=True) -> pd.DataFrame:
        """ 账户的历史订单详细信息

        Parameters
        ----------
        with_trade_results: bool, default False
            是否包含订单的成交结果

        Returns
        -------
        order_details: DataFrame:
            如果with_trade_results=False, 不包含成交结果信息：仅包含以下列
            - symbol: str, 交易标的股票代码
            - position: str, 交易标的的持仓方向，long/short
            - direction: str, 交易方向，buy/sell
            - order_type: str, 订单类型，market/limit
            - qty: int, 订单数量
            - price: float, 订单价格
            - submitted_time: datetime, 订单提交时间
            - status: str, 订单状态，filled/canceled

        order_result_details: DataFrame
            如果with_trade_results=True, 包含成交结果信息：包含以下列
            - symbol: str, 交易标的股票代码
            - position: str, 交易标的的持仓方向，long/short
            - direction: str, 交易方向，buy/sell
            - order_type: str, 订单类型，market/limit
            - qty: int, 订单申报数量
            - price: float, 订单申报价格
            - submitted_time: datetime, 订单提交时间
            - status: str, 订单状态，filled/canceled/partial-filled
            - price_filled: float, 成交价格
            - filled_qty: int, 成交数量
            - canceled_qty: int, 撤单数量
            - transaction_fee: float, 交易费用
            - execution_time: datetime, 成交时间
            - delivery_status: str, 交割状态，D/ND
        """
        pass

    def asset_pool_detail(self) -> pd.DataFrame:
        """ 返回asset_pool的详细信息，如果没有股票基本信息，则返回空DataFrame

        Returns
        -------
        asset_pool_detail: DataFrame
            asset_pool的详细信息
        """
        pass

    def manual_change_cash(self, amount) -> None:
        """ 手动修改现金，根据amount的正负号，增加或减少现金

        修改后持有现金/可用现金/总投资金额都会发生变化
        如果amount为负，且绝对值大于可用现金时，忽略该操作

        Parameters
        ----------
        amount: float
            现金

        Returns
        -------
        None
        """
        pass

    def manual_change_position(self, symbol, quantity, price, side=None) -> None:
        """ 手动修改仓位，查找指定标的和方向的仓位，增加或减少其持仓数量，同时根据新的持仓数量和价格计算新的持仓成本

        修改后持仓的数量 = 原持仓数量 + quantity
        如果找不到指定标的和方向的仓位，则创建一个新的仓位
        如果不指定方向，则查找当前持有的非零仓位，使用持有仓位的方向，如果没有持有非零仓位，则默认为'long'方向
        如果已经持有的非零仓位和指定的方向不一致，则忽略该操作，并打印提示
        如果quantity为负且绝对值大于可用数量，则忽略该操作，并打印提示

        Parameters
        ----------
        symbol: str
            交易标的代码
        quantity: float
            交易数量，正数表示买入，负数表示卖出
        price: float
            交易价格，用来计算新的持仓成本
        side: str, optional
            交易方向，'long' 表示买入，'short' 表示卖出, None表示取已有的不为0的仓位

        Returns
        -------
        None
        """
        pass

    def update_watched_prices(self) -> pd.DataFrame:
        """ 根据watch list返回清单中股票的信息：代码、名称、当前价格、涨跌幅
        同时更新self.watched_prices
        """
        pass

    def refresh_datasource_price_data(self, unit: str) -> None:
        """ 从data_channel中下载最新的价格数据，并更新到数据源中，确保实盘运行前交易策略可以获取到最新的数据"""
        pass

    # ============= functions related to trade config and logging ====================

    def new_sys_logger(self) -> logging.Logger:
        """ 返回一个系统logger

        Returns
        -------
        logger: logging.Logger
            系统信息logger
        """

        live_handler = logging.FileHandler(
                filename=sys_log_file_path_name(self.account_id, self.datasource),
                mode='a',
                encoding='utf-8',
                delay=False,
        )
        logger_live = logging.getLogger('live')
        logger_live.addHandler(live_handler)
        logger_live.setLevel(logging.DEBUG)
        logger_live.propagate = False

        return logger_live

    def init_system_logger(self) -> None:
        """ 检查系统logger属性是否已经设置，或者log文件存在，如果没有，则初始化系统logger属性

        Returns
        -------
        None
        """
        if not self.sys_log_file_exists:
            self.live_sys_logger = None
        if self.live_sys_logger is None:
            self.live_sys_logger = self.new_sys_logger()

    def clear_sys_log(self) -> str:
        """ 清除system_log文件中的全部内容，并返回文件名

        Returns
        -------
        sys_log_file_name: str
        系统log文件名
        """
        raise NotImplementedError

    def init_trade_log_file(self) -> None:
        """ 检查交易log文件是否存在且合法，如果不存在或格式不合法，则刷新文件

        Returns
        -------
        None
        """

        if self.trade_log_file_is_valid:
            pass
        else:
            self.renew_trade_log_file()

    def renew_trade_log_file(self) -> str:
        """ 创建一个新的trade_log记录文件，写入文件header，清除文件内容

        Returns
        -------
        log_file_path_name: str
            交易记录文件的路径和文件名
        """
        import csv
        log_file_path_name = trade_log_file_path_name(self.account_id, self.datasource)

        if os.path.exists(log_file_path_name):
            os.remove(log_file_path_name)

        with open(log_file_path_name, mode='w', encoding='utf-8') as f:
            writer = csv.writer(f)
            row = self.trade_log_file_headers
            writer.writerow(row)

        return log_file_path_name

    def write_trade_log_file(self, **log_content: dict) -> None:
        """ 写入log到trade_log记录文件的最后一行

        log文件必须存在，否则会报错

        Parameters
        ----------
        log_content: dict
            log信息，包括日期、时间、log内容等

        Raises
        ------
        FileNotFoundError
            如果log文件不存在

        """
        if not self.trade_log_file_is_valid:
            raise FileNotFoundError('trade log file does not exist or is not valid')

        base_log_content = {
            k: v for k, v in
            zip(self.trade_log_file_headers,
                [None] * len(self.trade_log_file_headers))
        }
        # remove keys from log_content that are not in base_log_content
        log_content = {
            k: v for k, v in
            log_content.items() if
            k in base_log_content
        }
        # add datetime to log_content
        log_content['datetime'] = self.get_current_tz_datetime().strftime("%Y-%m-%d %H:%M:%S")
        # update base_log_content with log_content
        base_log_content.update(log_content)

        # 调整各个数据的格式:
        for key in base_log_content:
            if key in ['qty_change', 'qty', 'available_qty_change', 'available_qty',
                       'cash_change', 'cash', 'available_cash_change', 'available_cash',
                       'cost_change', 'holding_cost', 'trade_cost', 'qty', 'trade_qty']:
                if base_log_content[key] is None:
                    continue
                base_log_content[key] = f'{base_log_content[key]:.3f}'

        import csv
        file_name = trade_log_file_path_name(self.account_id, self.datasource)
        with open(file_name, mode='a', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=self.trade_log_file_headers)
            # append log_content to the end of the file
            writer.writerow(base_log_content)

    def read_trade_log(self) -> pd.DataFrame:
        """ 读取trade_log记录文件的全部内容

        Returns
        -------
        trade_log: pd.DataFrame
        """
        pass

    def read_sys_log(self, row_count: int = None) -> list:
        """ 从系统log文件中读取文本信息，保存在一个列表中，如果指定row_count = N，则读取倒数N行

        Parameters
        ----------
        row_count: int, optional
        如果给出row_count，则只读取倒数row_count行文本，如果为None，读取所有文本

        Returns
        -------
        sys_logs: list of str
            逐行读取的系统log文本
        """

        log_file_path = sys_log_file_path_name(self.account_id, self.datasource)
        if not os.path.exists(log_file_path):
            return []
        with open(log_file_path, 'r') as f:
            # read last row_count lines from f
            lines = f.readlines()

            if row_count is None:
                row_count = len(lines)

            if row_count > 0:
                lines = lines[-row_count:]

        return lines

    def save_break_point(self) -> str:
        """ 保存工作断点

        Returns
        -------
        break_point_file_name: str
            断点文件路径
        """
        pass

    def load_break_point(self) -> dict:
        """ 从断点文件中读取信息并载入相关属性

        Returns
        -------
        break_point_data: dict
            从断点文件中读取的断点参数
        """
        pass

    def clear_break_point(self) -> None:
        """ 如果断点文件存在，删除该断点文件

        Returns
        -------
        None
        """
        pass

    def _daily_turnover_used(self, trading_date: date) -> float:
        """汇总 ``trading_date`` 当日已计入的订单名义成交额（不含本笔）。

        仅统计 ``status`` 为 ``submitted`` / ``filled`` / ``partial-filled`` 的订单；
        以 ``submitted_time`` 的日历日期为准；``submitted_time`` 为空则跳过。

        Parameters
        ----------
        trading_date : date
            交易日。

        Returns
        -------
        float
            ``abs(qty) * price`` 之和。
        """
        counted_statuses = frozenset({'submitted', 'filled', 'partial-filled'})
        df = query_trade_orders(self.account_id, data_source=self._datasource)
        if df is None or df.empty:
            return 0.0
        total = 0.0
        for _, row in df.iterrows():
            if row.get('status') not in counted_statuses:
                continue
            st = row.get('submitted_time')
            if st is None or (isinstance(st, float) and pd.isna(st)):
                continue
            order_day = pd.to_datetime(st).date()
            if order_day != trading_date:
                continue
            total += abs(float(row['qty'])) * float(row['price'])
        return float(total)

    def get_account_snapshot(
            self,
            as_of: Optional[datetime] = None,
            trading_date: Optional[date] = None,
    ) -> AccountSnapshot:
        """从账本组装风控用账户快照。

        Parameters
        ----------
        as_of : datetime or None, optional
            评估时刻；为 ``None`` 时使用 ``get_current_tz_datetime()`` 的本地时间。
        trading_date : date or None, optional
            日成交额统计日；为 ``None`` 时使用 ``as_of.date()``。

        Returns
        -------
        AccountSnapshot
            含持仓映射与 ``daily_turnover_used``（见 ``_daily_turnover_used`` 契约）。
        """
        if as_of is None:
            ts = self.get_current_tz_datetime()
            as_of_dt = pd.Timestamp(ts).to_pydatetime()
        else:
            as_of_dt = pd.Timestamp(as_of).to_pydatetime()
        td = trading_date if trading_date is not None else as_of_dt.date()

        pos_map: dict[tuple[str, str], float] = {}
        pos_df = get_account_positions(self.account_id, data_source=self._datasource)
        if pos_df is not None and not pos_df.empty:
            for _, row in pos_df.iterrows():
                sym = str(row['symbol'])
                pos = str(row['position'])
                pos_map[(sym, pos)] = float(row['qty'])

        used = self._daily_turnover_used(td)
        return AccountSnapshot(
                as_of=as_of_dt,
                positions=pos_map,
                daily_turnover_used=used,
                trading_date=td,
        )

    def submit_trade_order(self, symbol: str, position: str, direction: str,
                           order_type: str, qty: int, price: float) -> dict:
        """ 提交订单

        若构造时传入 ``risk_manager``，则在本函数写库前调用 ``get_account_snapshot`` 与
        ``RiskManager.evaluate``；拒绝时 ``send_message`` 记录英文拒单信息并返回空 ``dict``，
        不创建持仓、不写 ``sys_op_trade_orders``。通过时行为与历史版本一致：成功提交后从数据库回填
        ``status`` / ``submitted_time``，并调用 ``trade_io.validate_trade_order`` 保证返回 dict
        满足进入 Broker 队列的契约。

        Parameters
        ----------
        symbol: str
            交易标的代码
        position: str
            交易标的的持仓方向，long/short
        direction: str
            交易方向，buy/sell
        order_type: str
            订单类型，market/limit
        qty: int
            订单数量
        price: float
            订单价格

        Returns
        -------
        trade_order: dict
            订单信息；风控或提交失败时为空 ``dict``。
        """
        if order_type is None:
            order_type = 'market'

        self._last_risk_decision = None
        if self.risk_manager is not None:
            snap = self.get_account_snapshot()
            intent = OrderIntent(
                    symbol=symbol,
                    position=position,
                    direction=direction,
                    order_type=order_type,
                    qty=float(qty),
                    price=float(price),
                    notional_override=None,
            )
            decision = self.risk_manager.evaluate(snap, intent)
            if not decision.allowed:
                self._last_risk_decision = decision
                reject_msg = (
                        f'<RISK REJECTED> rule_id={decision.rule_id!r} reason={decision.reason!r} '
                        f'symbol={symbol!r} direction={direction!r} position={position!r} qty={qty} price={price}'
                )
                self.send_message(reject_msg, debug=False)
                append_live_trade_risk_log_line(self.account_id, reject_msg, self._datasource)
                return {}

        pos_id = get_or_create_position(account_id=self.account_id,
                                        symbol=symbol,
                                        position_type=position,
                                        data_source=self._datasource)

        # 生成交易订单dict
        trade_order = {
            'pos_id':         pos_id,
            'direction':      direction,
            'order_type':     order_type,  # TODO: order type is to be properly defined
            'qty':            qty,
            'price':          price,
            'submitted_time': None,
            'status':         'created',
        }

        order_id = record_trade_order(trade_order, data_source=self._datasource)
        # 提交交易订单
        if submit_order(order_id=order_id, data_source=self._datasource) is not None:
            trade_order['order_id'] = order_id
            saved = read_trade_order(order_id, data_source=self._datasource)
            trade_order['status'] = saved['status']
            st = saved.get('submitted_time')
            if st is not None and not isinstance(st, str):
                trade_order['submitted_time'] = pd.Timestamp(st).strftime('%Y-%m-%d %H:%M:%S')
            else:
                trade_order['submitted_time'] = st
            validate_trade_order(trade_order, context='Trader.submit_trade_order')

            return trade_order

        return {}

    def log_trade_result(self, full_trade_result) -> None:
        """ 根据返回的完整交易记录full_trade_result，生成交易记录
        trade_log和系统记录system_log，
        同时将交易记录记入log文件，将系统记录通过消息发送到trader

        Parameters
        ----------
        full_trade_result: dict
            一个字典，包含完整的交易结果信息，字典包含的内容与process_trade_result函数的返回值相同

        Returns
        -------
        None
        """
        # 获取交易结果和订单信息
        order_id = full_trade_result['order_id']
        pos, d, symbol = full_trade_result['position'], full_trade_result['direction'], full_trade_result['symbol']
        status = full_trade_result['order_status']

        filled_qty = full_trade_result['filled_qty']
        filled_price = full_trade_result['price']
        trade_cost = full_trade_result['transaction_fee']

        # TODO: 发现bug：
        #  如果一个订单分批完成，第一个结果应返回状态partial-filled，第二个结果返回状态filled
        #  但是在这里两个状态都会是partial-filled，需要查找原因并修改
        # send message to indicate execution of order
        self.send_message(f'<ORDER EXECUTED {order_id}>: '
                          f'{d}-{pos} of {symbol}: {status} with {filled_qty} @ {filled_price}')

        # 读取交易处理以后的账户信息和持仓信息
        pos_id = full_trade_result['pos_id']
        position = get_position_by_id(pos_id, data_source=self._datasource)
        qty, available_qty, cost = position['qty'], position['available_qty'], position['cost']
        # 读取持有现金
        account = get_account(self.account_id, data_source=self._datasource)
        cash_amount = account['cash_amount']
        available_cash = account['available_cash']
        name = get_symbol_names(datasource=self.datasource, symbols=symbol)[0]
        #
        qty_change = full_trade_result['qty_change']
        cash_amount_change = full_trade_result['cash_amount_change']
        trade_log = {
            'reason':                'order',
            'order_id':              order_id,
            'position_id':           pos_id,
            'symbol':                symbol,  # 股票代码
            'name':                  name,  # 股票名称
            'position_type':         pos,  # 'long'/'short'
            'direction':             d,  # 'buy'/'sell'
            'trade_qty':             filled_qty,  # 成交数量
            'price':                 filled_price,  # 成交价格
            'trade_cost':            trade_cost,  # 交易费用
            'qty_change':            qty_change,  #
            'qty':                   qty,
            'available_qty_change':  full_trade_result['available_qty_change'],
            'available_qty':         available_qty,
            'cost_change':           full_trade_result['cost_change'],
            'holding_cost':          cost,
            'cash_change':           cash_amount_change,
            'cash':                  cash_amount,
            'available_cash_change': full_trade_result['available_cash_change'],
            'available_cash':        available_cash,
        }
        self.write_trade_log_file(**trade_log)
        # 生成system_log 现金及持仓变动记录
        if qty_change != 0.:
            self.send_message(f'<RESULT RECORDED {order_id}>: position {symbol}({pos}) changed: '
                              f'own qyt: {qty - qty_change:.2f}->{qty:.2f}; '
                              f'available qyt: {available_qty - full_trade_result["available_qty_change"]:.2f}'
                              f'->{available_qty:.2f}; '
                              f'cost: {cost - full_trade_result["cost_change"]:.2f}->{cost:.2f}')
        if full_trade_result['cash_amount_change'] != 0:
            self.send_message(f'<RESULT LOGGED {order_id}>: account cash changed: '
                              f'cash: ¥{cash_amount - cash_amount_change:,.2f}->¥{cash_amount:,.2f}'
                              f'available: ¥{available_cash - full_trade_result["available_cash_change"]:,.2f}'
                              f'->¥{available_cash:,.2f}')

    def log_cash_delivery(self, delivery_result) -> None:
        """ 根据现金交割记录，生成详细trade_log和system_log
        并将trade_log和system_log记录到相应的文件或消息队列中

        Parameters
        ---------
        delivery_result: dict
            交割记录，一个字典，内容与deliver_trade_result函数的返回值一致
            {
                'order_id': int, 交割的订单的ID, 总是等于交易结果的order_id
                'account_id': int, 更新的账户ID，如果没有更新则为None
                'pos_id' : int, 更新的持仓ID，如果没有更新则为None
                'symbol': str, 更新的持仓代码，如果没有更新则为None
                'position': str, 更新的持仓方向，如果没有更新则为None
                'prev_qty': float, 更新前的资产可用持仓数量，如果没有更新则为None
                'updated_qty': float, 更新后的资产可用持仓数量，如果没有更新则为None
                'prev_amount': float, 更新前的账户可用现金余额，如果没有更新则为None
                'updated_amount': float, 更新后的账户可用现金余额，如果没有更新则为None
                'delivery_status': str, 更新后订单的交割状态，如果正常交割，则为'DL',否则为None
            }

        Returns
        -------
        None
        """
        if delivery_result['delivery_status'] is None:  # 如果未发生交割，则返回
            return
        order_id = delivery_result['order_id']
        if delivery_result['updated_amount'] is None:  # 如果交割结果不含现金，则返回
            return

        symbol = delivery_result['symbol']
        pos_type = delivery_result['position']
        account = get_account(account_id=self.account_id, data_source=self.datasource)
        account_name = account['user_name']
        prev_amount = delivery_result['prev_amount']
        updated_amount = delivery_result['updated_amount']
        color_tag = 'bold red' if prev_amount > updated_amount else 'bold green'
        # 生成trade_log并写入文件
        trade_log = {
            'reason':                'delivery',
            'order_id':              order_id,
            'position_id':           delivery_result['pos_id'],
            'symbol':                symbol,
            'position_type':         pos_type,
            'name':                  get_symbol_names(datasource=self.datasource, symbols=symbol)[0],
            'cash_change':           0.,
            'cash':                  account['cash_amount'],
            'available_cash_change': updated_amount - prev_amount,
            'available_cash':        updated_amount
        }
        self.write_trade_log_file(**trade_log)
        # 发送system log信息
        self.send_message(f'<RESULT DELIVERED {order_id}>: <{account_name}-{self.account_id}> available cash:'
                          f'[{color_tag}]¥{prev_amount:.3f}->¥{updated_amount:.3f}[/{color_tag}]')

    def log_qty_delivery(self, delivery_result) -> None:
        """ 根据股票持仓交割记录，生成详细的trade_log和system_log
        并将trade_log和system_log记录到相应的文件或消息队列中

        Parameters
        ---------
        delivery_result: dict
            交割记录，一个字典，内容与deliver_trade_result函数的返回值一致
            {
                'order_id': int, 交割的订单的ID, 总是等于交易结果的order_id
                'account_id': int, 更新的账户ID，如果没有更新则为None
                'pos_id' : int, 更新的持仓ID，如果没有更新则为None
                'symbol': str, 更新的持仓代码，如果没有更新则为None
                'position': str, 更新的持仓方向，如果没有更新则为None
                'prev_qty': float, 更新前的资产可用持仓数量，如果没有更新则为None
                'updated_qty': float, 更新后的资产可用持仓数量，如果没有更新则为None
                'prev_amount': float, 更新前的账户可用现金余额，如果没有更新则为None
                'updated_amount': float, 更新后的账户可用现金余额，如果没有更新则为None
                'delivery_status': str, 更新后订单的交割状态，如果正常交割，则为'DL',否则为None
            }

        Returns
        -------
        None
        """
        if delivery_result['delivery_status'] is None:  # 如果未发生交割，则返回
            return
        order_id = delivery_result['order_id']
        if delivery_result['updated_qty'] is None:  # 如果交割结果不含股票，则返回
            return

        pos = get_position_by_id(pos_id=delivery_result['pos_id'], data_source=self.datasource)
        symbol = pos['symbol']
        pos_type = pos['position']
        prev_qty = delivery_result['prev_qty']
        updated_qty = delivery_result['updated_qty']
        color_tag = 'bold red' if prev_qty > updated_qty else 'bold green'

        name = get_symbol_names(self.datasource, symbols=symbol)[0]
        # 生成trade_log并写入文件
        trade_log = {
            'reason':               'delivery',
            'order_id':             order_id,
            'position_id':          delivery_result['pos_id'],
            'symbol':               symbol,
            'position_type':        pos_type,
            'name':                 get_symbol_names(datasource=self.datasource, symbols=pos['symbol'])[0],
            'qty_change':           0.,
            'qty':                  pos['qty'],
            'available_qty_change': updated_qty - prev_qty,
            'available_qty':        updated_qty,
        }
        self.write_trade_log_file(**trade_log)
        # 发送system log信息
        self.send_message(f'<RESULT DELIVERED {order_id}>: <{name}-{symbol}@{pos_type} side> available qty:'
                          f'[{color_tag}]{prev_qty}->{updated_qty} [/{color_tag}]')

    def log_manual_cash_change(self, cash_change_detail) -> None:
        """ 当手动调整现金时，生成详细的trade_log和system_log
        并将trade_log和system_log记录到相应的文件或消息队列中

        Parameters
        ---------
        cash_change_detail: dict
            现金变动详情，包含：
            {
                'cash_change': float, 持有现金变动量
                'cash': float, 变动后持有现金总额
                'available_cash_change': float, 可用现金变动量
                'available_cash': float, 变动后可用现金总额
            }

        Returns
        -------
        None
        """
        pass

    def log_manual_qty_change(self, qty_change_detail) -> None:
        """ 当手动调整持仓时，生成详细的trade_log和system_log
        并将trade_log和system_log记录到相应的文件或消息队列中

        Parameters
        ---------
        qty_change_detail: dict
            持仓变动详情，包含：
            {
                'pos_id': int, 发生变动的持仓ID
                'qty_change': float, 发生的持仓数量变动
                'available_qty_change': float, 发生的可用持仓变动量
                'cost_change': float, 发生的持仓成本变动量
            }

        Returns
        -------
        None
        """
        pass

    # ============ definition of tasks ================
    def _start(self) -> None:
        """ 启动交易系统 """
        pass

    def _stop(self) -> None:
        """ 停止交易系统 """
        pass

    def _sleep(self) -> None:
        """ 休眠交易系统 """
        pass

    def _wakeup(self) -> None:
        """ 唤醒交易系统 """
        pass

    def _pause(self) -> None:
        """ 暂停交易系统 """
        pass

    def _resume(self) -> None:
        """ 恢复交易系统 """
        pass

    def _run_strategy(self, step_index) -> int:
        """ 运行交易策略

        1，读取实时数据，设置operator的数据分配
        2，根据strtegy_ids设定operator的运行模式，生成交易信号
        3，解析信号为交易订单，并将交易订单发送到交易所的订单队列
        4，将交易订单的ID保存到数据库，更新账户和持仓信息
        5，生成交易订单状态信息推送到信息队列

        Parameters
        ----------
        step_index: int
            当前运行的任务步骤索引，对应于self.task_daily_schedule中的索引

        Returns
        -------
        submitted_qty: int
            提交的交易订单数量
        """
        pass

    def _process_result(self, result) -> None:
        """ 从result_queue中读取并处理交易结果

        1，处理交易结果，更新账户和持仓信息
        2，处理交易结果的交割，记录交割结果（未达到交割条件的交易结果不会被处理）
        3，生成交易结果信息推送到信息队列

        Parameters
        ----------
        result: dict
            交易结果

        Returns
        -------
        None
        """
        pass

    def _pre_open(self) -> None:
        """ pre_open处理所有应该在开盘前完成的任务，包括运行中断后重新开始trader所需的初始化任务：

        - 确保data_source重新连接,
        - 扫描数据源，下载缺失的数据
        - 处理订单的交割
        - 获取当日实时价格
        """
        pass

    def _post_close(self) -> None:
        """ 所有收盘后应该完成的任务

        1，处理当日未完成的交易信号，生成取消订单，并记录订单取消结果
        2，处理当日已成交的订单结果的交割，记录交割结果
        3，生成消息发送到消息队列
        """
        pass

    # def _change_date(self) -> None:
    #     """ 改变日期，在日期改变（午夜）前执行的操作，包括：
    #
    #     - 处理前一日交易的交割
    #     - 处理前一日获取的实时数据、并准备下一日的实时数据
    #     - 检查下一日是否是交易日，并更新相关的运行参数
    #     - 重新生成agenda
    #     - 生成消息发送到消息队列
    #     """
    #     raise NotImplementedError

    def _market_open(self) -> None:
        """ 开市时操作：

        1，启动broker的主循环，将broker的status设置为running
        2，生成消息发送到消息队列
        """
        pass

    def _market_close(self) -> None:
        """ 收市时操作：

        1，停止broker的主循环，将broker的status设置为stopped
        2，生成消息发送到消息队列
        """
        pass

    def _refill(self, tables: str, duration: int = 1, channel=None) -> None:
        """ 补充数据库内的历史数据
        通过tables指定需要更新的数据表名称

        Parameters
        ----------
        tables: str
            需要更新的数据表名称, 可以是单个表名，也可以是多个表名，用逗号分隔
        duration: str
            更新数据的周期，单位为天

        Returns
        -------
        None
        """
        pass

    # ================ task operations =================
    def _run_task(self, task, *args: Any, run_in_main_thread=False) -> None:
        """ 运行任务，这个API不应该开放给用户使用，而是应该在trader的主循环中被调用

        Parameters
        ----------
        task: str
            任务名称
        *args: tuple
            任务参数
        run_in_main_thread: bool, default False
            是否仅在主线程中运行任务
            如果设置为False，少数new_thread_tasks中的任务可以在新进程中运行
        """

        available_tasks = {
            'pre_open':           self._pre_open,
            'open_market':        self._market_open,
            'close_market':       self._market_close,
            'post_close':         self._post_close,
            'run_strategy':       self._run_strategy,
            'process_result':     self._process_result,
            'acquire_live_price': self._update_live_price,
            # 'change_date':        self._change_date,
            'start':              self._start,
            'stop':               self._stop,
            'sleep':              self._sleep,
            'wakeup':             self._wakeup,
            'pause':              self._pause,
            'resume':             self._resume,
            'refill':             self._refill,
        }

        if task is None:
            return
        if not isinstance(task, str):
            err = ValueError(f'task must be a string, got {type(task)} instead.')
            raise err

        if task not in available_tasks.keys():
            err = ValueError(f'Invalid task name: {task}')
            raise err

        task_func = available_tasks[task]

        async_tasks = ['acquire_live_price', 'run_strategy']
        if (not run_in_main_thread) and (task in async_tasks):
            self.send_message(f'will run async task: {task} with args: {args}', debug=True)
            run_async_task(task_func, *args)
        else:
            self.send_message(f'running sync task: {task} with args: {args}', debug=True)
            run_sync_task(task_func, *args)

    # =============== internal methods =================

    def _add_task_to_queue(self, task) -> None:
        """ 添加任务到任务队列

        Parameters
        ----------
        task: str
            任务名称
        """
        self.send_message(f'putting task {task} into task queue', debug=True)
        self.task_queue.put(task)

    def _add_task_from_schedule(self, current_time=None) -> None:
        """ 根据当前时间从任务日程中添加任务到任务队列，只有到时间时才添加任务。

        当多条任务同时满足 ``task_time <= current_time`` 时，按计划时间升序入队，
        以保证队列执行顺序与交易日时间顺序一致。

        Parameters
        ----------
        current_time: datetime.time, optional
            当前时间, 只有任务计划时间小于等于当前时间时才添加任务
            如果current_time为None，则使用当前系统时间，给出current_time的目的是为了方便测试
        """
        if current_time is None:
            current_time = self.get_current_tz_datetime().time()  # 产生本地时间
        # 对比当前时间和任务日程中的任务时间，如果任务时间小于等于当前时间，添加任务到任务队列并删除该任务
        # 从后向前遍历，避免 pop(idx) 后后续索引错位导致漏处理
        expired_tasks = []
        for idx in range(len(self.task_daily_schedule) - 1, -1, -1):
            task_tuple = self.task_daily_schedule[idx]
            task_time = pd.to_datetime(task_tuple[0], utc=True).time()
            # 当task_time小于等于current_time时，添加task，同时删除该task
            if task_time <= current_time:
                self.task_daily_schedule.pop(idx)
                self.send_message(f'adding task: {task_tuple} from agenda', debug=True)
                if len(task_tuple) == 3:
                    task = task_tuple[1:3]
                elif len(task_tuple) == 2:
                    task = task_tuple[1]
                else:
                    err = ValueError(f'Invalid task tuple: No task found in {task_tuple}')
                    raise err

                expired_tasks.append((task_time, idx, task, task_tuple))

        # 统一按时间正序入队，保证执行顺序与日程时间顺序一致
        expired_tasks.sort(key=lambda item: (item[0], item[1]))
        for task_time, _, task, task_tuple in expired_tasks:
            self.send_message(f'current time {current_time} >= task time {task_time}, '
                              f'adding task: {task} from agenda ({task_tuple})', debug=True)
            self._add_task_to_queue(task)

    def _initialize_schedule(self, current_time=None) -> None:
        """ 初始化交易日的任务日程, 在任务清单中添加以下任务：
        1. 每日固定事件如开盘、收盘、交割等
        2. 每日需要定时执行的交易策略
        3. 定时下载的实时数据

        Parameters
        ----------
        current_time: datetime.time, optional
            当前时间, 生成任务计划后，需要将当天已经过期的任务删除，即计划时间早于current_time的任务
            如果current_time为None，则使用当前系统时间，给出current_time的目的是为了方便测试
        """
        # if current_time is None then use current system time
        if current_time is None:
            # current_time = pd.to_datetime('now', utc=True).tz_convert(TIME_ZONE).time()  # 产生UTC时间
            current_time = self.get_current_tz_datetime().time()  # 产生本地时间
        self.send_message('initializing agenda...', debug=True)

        if self.task_daily_schedule:
            # 如果任务日程非空列表，直接返回
            self.send_message('task agenda is not empty, no need to initialize agenda', debug=True)
            return
        self.task_daily_schedule = create_daily_task_schedule(
                operator=self.operator,
                is_trade_day=self.is_trade_day,
                market_open_time_am=self.market_open_time_am,
                market_close_time_am=self.market_close_time_am,
                market_open_time_pm=self.market_open_time_pm,
                market_close_time_pm=self.market_close_time_pm,
                live_price_frequency=self.live_price_freq,
                open_close_timing_offset=self.open_close_timing_offset,
                daily_refill_tables=self.daily_refill_tables,
                weekly_refill_tables=self.weekly_refill_tables,
                monthly_refill_tables=self.monthly_refill_tables,
        )
        self.send_message(f'created complete daily schedule (to be further adjusted): {self.task_daily_schedule}',
                          debug=True)
        # 根据当前时间删除过期的任务
        moa = pd.to_datetime(self.market_open_time_am).time()
        mca = pd.to_datetime(self.market_close_time_am).time()
        moc = pd.to_datetime(self.market_open_time_pm).time()
        mcc = pd.to_datetime(self.market_close_time_pm).time()
        if current_time < moa:
            # before market morning open, keep all tasks
            self.send_message('before market morning open, keeping all tasks', debug=True)
        elif moa < current_time < mca:
            # market open time, remove all task before current time except pre_open
            self.send_message('market open, removing all tasks before current time except pre_open and open_market',
                              debug=True)
            self.task_daily_schedule = [task for task in self.task_daily_schedule if
                                        (pd.to_datetime(task[0]).time() >= current_time) or
                                        (task[1] in ['pre_open',
                                                     'open_market'])]
        elif mca < current_time < moc:
            # before market afternoon open, remove all task before current time except pre_open, open_market and sleep
            self.send_message('before market afternoon open, removing all tasks before current time '
                              'except pre_open, open_market and sleep', debug=True)
            self.task_daily_schedule = [task for task in self.task_daily_schedule if
                                        (pd.to_datetime(task[0]).time() >= current_time) or
                                        (task[1] in ['pre_open',
                                                     'open_market',
                                                     'close_market'])]
        elif moc < current_time < mcc:
            # market afternoon open, remove all task before current time except pre_open, open_market, sleep, and wakeup
            self.send_message('market afternoon open, removing all tasks before current time '
                              'except pre_open, open_market, sleep and wakeup', debug=True)
            self.task_daily_schedule = [task for task in self.task_daily_schedule if
                                        (pd.to_datetime(task[0]).time() >= current_time) or
                                        (task[1] in ['pre_open',
                                                     'open_market',
                                                     'close_market'])]
        elif mcc < current_time:
            # after market close, remove all tasks before current time except pre_open and post_close
            self.send_message('market closed, removing all tasks before current time except '
                              'pre_open and post_close',
                              debug=True)
            # previously considered to add refill), but looks like it is not the best practice,
            # because this will result in multiple refill tasks if the user restart the trader
            # for many times after 16:00, this might not be the ideal case,
            self.task_daily_schedule = [task for task in self.task_daily_schedule if
                                        (pd.to_datetime(task[0]).time() >= current_time) or
                                        (task[1] in ['pre_open',
                                                     'post_close', ])]
        else:
            err = ValueError(f'Invalid current time: {current_time}')
            raise err

        self.send_message(f'adjusted daily schedule: {self.task_daily_schedule}', debug=True)

    def _update_live_price(self) -> None:
        """获取实时数据，并将实时数据更新到self.live_price中

        生成的live_price数据格式如下：
        live_price = pd.DataFrame(
            index=symbols,
            data={'price': prices},
        )
        其中symbols是资产池中的资产代码，与self.asset_pool中的代码一致，prices是对应的实时价格数据
        """
        pass

    TASK_WHITELIST = {
        'stopped':  ['start'],
        'running':  ['stop', 'sleep', 'pause', 'run_strategy', 'process_result', 'pre_open',
                     'open_market', 'close_market', 'acquire_live_price'],
        'sleeping': ['wakeup', 'stop', 'pause', 'pre_open', 'close_market',
                     'process_result',  # 如果交易结果已经产生，哪怕处理时Trader已经处于sleeping状态，也应该处理完所有结果
                     'open_market', 'post_close', 'refill'],
        'paused':   ['resume', 'stop'],
    }


def refill_missing_datasource_data(operator,
                                   trader,
                                   datasource) -> None:
    """ 针对日频或以上的数据，检查数据源中的数据可用性，下载缺失的数据到数据源

    在trader运行过程中，为了避免数据缺失，检查当前Datasource中的数据是否已经填充到最新日期，
    如果没有，则下载缺失的数据到数据源中，以便后续使用

    Parameters
    ----------
    operator: qt.Operator
        Operator交易员对象
    trader: Trader
        Trader交易对象
    datasource: qt.Datasource
        Datasource数据源对象

    Returns
    -------
    None
    """

    # find out datasource availabilities, refill data source if table data not available
    op_data_types = operator.op_data_types
    op_data_freq = operator.op_data_freq
    related_tables = []
    for dtype in op_data_types:
        related_tables.extend(dtype.data_table_names)

    if len(related_tables) == 0:
        related_tables = ['stock_daily']
    elif len(related_tables) >= 1:
        pass
    table_availabilities = trader.datasource.overview(tables=related_tables, print_out=False)
    last_available_date = table_availabilities['max2'].max()
    try:
        last_available_date = pd.to_datetime(last_available_date)
    except:
        last_available_date = trader.get_current_tz_datetime() - pd.Timedelta(value=100, unit='d')

    from qteasy.utilfuncs import prev_market_trade_day
    today = trader.get_current_tz_datetime().strftime('%Y%m%d')
    last_trade_day = prev_market_trade_day(today) - pd.Timedelta(value=1, unit='d')
    if last_available_date < last_trade_day:
        # no need to refill if data is already filled up til yesterday

        symbol_list = trader.asset_pool.copy()  # to prevent from changing the config

        symbol_list.extend(['000300.SH', '000905.SH', '000001.SH', '399001.SZ', '399006.SZ'])
        at_raw = str(trader.asset_type).strip()
        at_parts = str_to_list(at_raw) if at_raw else ['E']
        if 'IDX' not in at_parts:
            at_parts.append('IDX')
        refill_asset_types = ', '.join(at_parts)
        start_date = last_available_date
        end_date = trader.get_current_tz_datetime()
        from qteasy.core import refill_data_source
        refill_data_source(
                data_source=datasource,
                channel='tushare',
                tables=related_tables,
                start_date=start_date.strftime('%Y%m%d'),
                end_date=end_date.to_pydatetime().strftime('%Y%m%d'),
                symbols=symbol_list,
                asset_types=refill_asset_types,
                parallel=True,
                refresh_trade_calendar=False,
                refill_dependent_tables=False,
        )

    return None