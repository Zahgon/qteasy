# coding=utf-8
# ======================================
# File:     trader_tui.py
# Author:   Jackie PENG
# Contact:  jackie.pengzhao@gmail.com
# Created:  2024-04-08
# Desc:
#   Terminal User Interface (TUI) for
# qteasy live trade system.
# ======================================

import sys
import time

from threading import Thread

from rich.text import Text
from textual.screen import ModalScreen

from textual import (
    work,
    on,
)
from textual.app import (
    App,
    ComposeResult,
)

from textual.containers import (
    Grid,
    Horizontal,
)

from textual.widgets import (
    Header,
    Footer,
    Button,
    Static,
    RichLog,
    DataTable,
    TabbedContent,
    Tree,
    Digits,
)

from textual.widgets import (
    TabPane,
    Label,
    Input,
)

from qteasy.utilfuncs import sec_to_duration


class SysLog(RichLog):
    """A widget to display system logs."""

    BINDINGS = [
        ("ctrl+p", "pause_trader", "Pause"),
        ("ctrl+r", "resume_trader", "Resume"),
    ]

    def write_with_timestamp(self, msg:str) -> None:
        """Write a message to the log, adding Time infor before the message."""
        from qteasy.utilfuncs import get_current_timezone_datetime
        datetime = get_current_timezone_datetime(time_zone='local').strftime("%Y-%m-%d %H:%M:%S")
        msg = f"[{datetime}] - {msg}"
        self.write(msg)

        return


class StrategyTree(Tree):
    """A widget to display the strategies."""

    BINDINGS = [
        ("shift+c", "change", "Change"),
    ]

    def action_change(self) -> None:
        """ Action to change the strategy."""
        pass


class HoldingTable(DataTable):
    """A widget to display current holdings."""

    BINDINGS = [
        ("ctrl+b", "buy_stock", "Buy"),
        ("ctrl+s", "sell_stock", "Sell"),
        ("shift+c", "change", "Change"),
        ("ctrl+r", "refresh_table", "Refresh"),
    ]

    df_columns = ("name", "qty", "available_qty", "current_price", "cost",
                  "total_cost", "market_value", "profit", "profit_ratio")
    headers = ("Symbol",
               "Name", "Qty", "Available", "Price", "Cost",
               "Total Cost", "Value", "Profit", "Profit Ratio")

    def action_buy_stock(self) -> None:
        """ Action to buy a stock."""
        pass

    def action_sell_stock(self) -> None:
        """ Action to sell a stock."""
        pass

    def action_change(self) -> None:
        """ Action to change the strategy."""
        pass

    def action_refresh_table(self) -> None:
        """ refresh table"""
        pass

    def get_sel_symbol_price_and_position(self):
        """ Get the selected symbol and price in the watch list."""
        pass


class OrderTable(DataTable):
    """A widget to display current holdings."""

    BINDINGS = [
        ("ctrl+b", "buy_stock", "Buy"),
        ("ctrl+s", "sell_stock", "Sell"),
        ("ctrl+shift+c", "cancel_order", "Cancel"),
        ("ctrl+r", "refresh_table", "Refresh"),
    ]

    df_columns = ("symbol", "position", "direction", "order_type", "qty", "price_quoted",
                  "submitted_time", "status", "price_filled", "filled_qty", "canceled_qty", "transaction_fee",
                  "execution_time",  "delivery_status")

    headers = ("ID",
               "Symbol", "Position", "Side", "Type", "Qty", "Quote",
               "Submitted", "Status", "Filled Price", "Filled Qty", "Canceled Qty", "Fee",
               "Execution Time", "Delivery")

    def action_buy_stock(self) -> None:
        """ Action to buy a stock."""
        pass

    def action_sell_stock(self) -> None:
        """ Action to sell a stock."""
        pass

    def action_cancel_order(self) -> None:
        """ Action to cancel an order."""
        pass

    def action_refresh_table(self) -> None:
        """ refresh table"""
        pass

    def get_sel_symbol_and_position(self):
        """ Get the selected symbol and price in the watch list."""
        pass


class WatchTable(DataTable):
    """A widget to display current holdings."""

    BINDINGS = [
        ("ctrl+a", "add_symbol", "Add"),
        ("delete", "remove_symbol", "Remove"),
        ("ctrl+b", "buy_stock", "Buy"),
        ("ctrl+s", "sell_stock", "Sell"),
        ("ctrl+r", "refresh_table", "Refresh"),
    ]

    df_columns = ("name", "close", "pre_close", "open", "high",
                  "low", "vol", "amount", "change")

    headers = ("Symbol",
               "Name", "Price", "Last Close", "Open", "High",
               "Low", "Volume", "Amount", "Change")

    def action_add_symbol(self) -> None:
        """Action to add a symbol to watch list from a dialog."""
        pass

    def action_remove_symbol(self) -> None:
        """Action to remove selected symbol, if no symbol selected, don't do anything."""
        pass

    def action_buy_stock(self) -> None:
        """ Action to buy a stock."""
        pass

    def action_sell_stock(self) -> None:
        """ Action to sell a stock."""
        pass

    def action_refresh_table(self) -> None:
        """ refresh table"""
        pass

    def get_sel_symbol_and_price(self):
        """ Get the selected symbol and price in the watch list."""
        pass


class TradeLogTable(DataTable):
    """A widget to display all trade logs."""

    BINDINGS = [
        ("ctrl+r", "refresh_table", "Refresh"),
    ]

    df_columns = ("datetime", "reason", "symbol", "name", "position_type",
                  "direction", "trade_qty", "price", "trade_cost", "qty",
                  "available_qty", "holding_cost", "cash", "available_cash")

    headers = ("ID",
               "Date", "Reason", "Symbol", "Name", "Position",
               "Direction", "Qty", "Price", "Trade fee", "Holding",
               "Available", "Holding cost", "Own cash", "Available cash")

    def action_refresh_table(self) -> None:
        """ refresh table"""
        pass


class Tables(TabbedContent):
    """A widget to display tables."""

    def compose(self) -> ComposeResult:
        pass


class InfoPanel(TabbedContent):
    """A widget to display information."""

    def compose(self) -> ComposeResult:
        pass


class DisplayPanel(Horizontal):
    """A widget to display the key information."""

    def compose(self) -> ComposeResult:
        pass


class InputScreen(ModalScreen):
    """Screen that prints a prompt and takes input from user"""

    def __init__(self, question: str) -> None:
        self.question = question
        self.input_string = ''
        super().__init__()

    def compose(self) -> ComposeResult:
        pass

    @on(Input.Changed, "#input_box")
    def handle_input_changed(self, event: Input.Changed) -> None:
        pass

    @on(Input.Submitted, "#input_box")
    def handle_input(self, event: Input.Submitted) -> None:
        pass

    @on(Button.Pressed, "#ok")
    def handle_ok(self) -> None:
        pass

    @on(Button.Pressed, "#cancel")
    def handle_cancel(self) -> None:
        pass


class QuitScreen(ModalScreen):
    """Screen with a dialog to quit."""

    def compose(self) -> ComposeResult:
        pass

    def on_button_pressed(self, event: Button.Pressed) -> None:
        pass


class TraderApp(App):
    """A Textual app to manage stopwatches."""

    CSS_PATH = "tui_style.tcss"
    BINDINGS = [
        ("d", "toggle_dark", "Dark mode"),
        ("ctrl+q", "request_quit", "Quit app"),
    ]

    def __init__(self, trader, *args, **kwargs):
        """ Initialize the app with a trader.

        Parameters
        ----------
        trader : Trader
            A trader object to manage the trades.
        """
        super().__init__(*args, **kwargs)
        self.dark:bool = True
        self.trader = trader
        self.status:str = 'init'
        self.refresh_ui = True

    def trader_event_loop(self):
        """ Event loop for the trader. continually check message queue of trader and broker,
        and update the UI accordingly.

        this event loop should be running in a separate thread.

        """
        pass

    @work(exclusive=True, thread=True)
    def refresh_holdings(self):
        """Refresh the holdings table."""
        pass

    @work(exclusive=True, thread=True)
    def refresh_order(self):
        """Refresh the order table."""
        pass

    @work(exclusive=True, thread=True)
    def refresh_watches(self):
        """Refresh the watch list."""
        pass

    @work(exclusive=True, thread=True)
    def refresh_trade_log(self):
        """Refresh the trade log table."""
        pass

    @work(exclusive=True, thread=True)
    def refresh_info_panels(self, trader_info):
        """Refresh the information panel"""
        pass

    @work(exclusive=True, thread=True)
    def refresh_values(self, trader_info):
        """Refresh the total value, earning and cash."""
        pass

    @work(exclusive=True, thread=True)
    def refresh_operator_tree(self):
        """Refresh the operator tree.
        The operator tree has 3 layers of nodes:
        1. Timing: strategy timings
        2. Strategy: strategies
        3. Properties: strategy properties
        """
        pass

    def compose(self) -> ComposeResult:
        """Create child widgets for the app."""
        pass

    def on_mount(self) -> None:
        """Actions to perform after mounting the app."""
        pass

    def _on_exit_app(self) -> None:
        """Actions to perform before exiting the app.
        """
        pass

    def action_toggle_dark(self) -> None:
        """An action to toggle dark mode."""
        pass

    def action_pause_trader(self) -> None:
        """ Parse the trader"""
        pass

    def action_resume_trader(self) -> None:
        """ Resume the trader"""
        pass

    def submit_order(self, symbol, position, qty, price, direction) -> None:
        """ Action to buy a stock.

        Parameters
        ----------
        symbol : str
            The symbol of the stock to buy.
        position : str
            The position of the stock to buy.
        qty : float
            The quantity of the stock to buy.
        price : float
            The price of the stock to buy.
        direction : str
            The direction of the order, 'buy' or 'sell'.

        Returns
        -------
        None
        """

        syslog = self.query_one(SysLog)

        trade_order = self.trader.submit_trade_order(
                symbol=symbol,
                qty=qty,
                price=price,
                position=position,
                direction=direction,
                order_type='market',
        )
        if trade_order:
            self.trader.broker.order_queue.put(trade_order)
            order_id = trade_order['order_id']
            syslog.write_with_timestamp(
                    f'Order <{order_id}> has been submitted to broker: '
                    f'{trade_order["direction"]} {trade_order["qty"]:.1f} of {symbol} '
                    f'at price {trade_order["price"]:.2f}'
            )
        else:
            decision = self.trader.last_risk_decision
            if decision is not None and not decision.allowed:
                syslog.write_with_timestamp(
                        f'Order submission rejected by risk manager: '
                        f'rule_id={decision.rule_id!r}, reason={decision.reason!r}'
                )
            else:
                syslog.write_with_timestamp('Order submission failed.')

        if not self.trader.is_market_open:
            syslog.write_with_timestamp(
                    f'Market is not open, order might not be executed immediately'
            )

        return

    def action_cancel_order(self) -> None:
        """ Action to cancel an order."""
        # def confirm_cancel(confirmed:bool) -> None:
        #     if confirmed:
        #         self.trader.add_task('cancel')
        #     self.refresh_ui = True
        #
        # self.refresh_ui = False
        # self.push_screen(QuitScreen(), confirm_cancel)
        raise NotImplementedError

    def action_request_quit(self) -> None:
        """Action to display the quit dialog."""
        pass

