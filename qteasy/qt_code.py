# coding=utf-8
# ======================================
# File:     qt_code.py
# Author:   Jackie PENG
# Contact:  jackie.pengzhao@gmail.com
# Created:  2024-10-20
# Desc:
#   Definition of class QtCode, storing
# and managing different market symbols.
# ======================================


from typing import Optional, Union

from .utilfuncs import AVAILABLE_ASSET_TYPES


def _is_valid_code(code: str) -> bool:
    """ check if the code is legal

    """
    pass


def _infer_symbol_market(code) -> Optional[tuple[str, str]]:
    """ infer the symbol and market from the code as a tuple:

    Parameters
    ----------
    code : str
        code or symbol

    Returns
    -------
    tuple(str, str), optional
        symbol and market
    """
    pass


def _infer_asset_type(symbol, market):
    """ infer the asset type according to symbol and market

    """
    pass


class QtCode:
    """ special string class for market symbols, with properties
    that can be used to identify market types, and easy access of
    stock symbols and asset types

    """

    market_names = {
        'SZ': 'Shenzhen',
        'SH': 'Shanghai',
        'BJ': 'Beijing',
        'OF': 'Out market Fund',
        'DCE': 'Dalian Commodity Exchange',
        'ZCE': 'Zhengzhou Commodity Exchange',
        'CFX': 'China Financial Exchange',
        'INE': 'International Exchange',
        'GFE': 'Guangzhou Futures Exchange',
        'SHF': 'Shanghai Futures Exchange',
        'HK': 'Hong Kong',
        'US': 'United States',
    }

    def __init__(self, code_or_symbol=None, *, market=None, asset_type=None):
        """ initialize the QtCode object

        Parameters
        ----------
        code_or_symbol : str
            the market symbol or complete code with market separated by a dot
        market : str
            the market of the symbol
        asset_type : str
            the asset type of the symbol
        """
        self._symbol = None
        self._market = None
        self._asset_type = None
        self._code = None

        if _is_valid_code(code_or_symbol):
            if market is None:
                symbol, market = _infer_symbol_market(code_or_symbol)
            else:
                symbol, _ = _infer_symbol_market(code_or_symbol)

            if asset_type is None:
                asset_type = _infer_asset_type(symbol, market)

            self._parse_code(symbol, market, asset_type)
        else:
            raise ValueError(f'Invalid code: {code_or_symbol}')

    def _parse_code(self, symbol, market, asset_type) -> None:
        """ check if symbol matches market and asset type
        if so, return the code, otherwise raise ValueError
        """
        pass

    @property
    def code(self):
        pass

    @property
    def market(self):
        pass

    @property
    def market_name(self):
        pass

    @property
    def symbol(self):
        pass

    @property
    def asset_type(self):
        pass

    def upper(self):
        return self.code.upper()

    def lower(self):
        return self.code.lower()

    def title(self):
        pass

    def __get__(self, instance, owner):
        return self.code

    def __iter__(self):
        return iter(self.code)

    def __str__(self):
        return self.code

    def __repr__(self):
        return self.code

    def __eq__(self, other):
        return self.code == other

    def __hash__(self):
        return hash(self.code)

    def __ne__(self, other):
        return self.code != other

    def __lt__(self, other):
        return self.code < other

    def __le__(self, other):
        return self.code <= other

    def __gt__(self, other):
        return self.code > other

    def __ge__(self, other):
        return self.code >= other

    def __add__(self, other):
        return self.code + other

    def __radd__(self, other):
        return other + self.code

    def __mul__(self, other):
        return self.code * other

    def __rmul__(self, other):
        return other * self.code

    def __contains__(self, item):
        return item in self.code

    def __getitem__(self, item):
        return self.code[item]

    def __setitem__(self, key, value):
        self.code[key] = value

    def __delitem__(self, key):
        del self.code[key]

    def __len__(self):
        return len(self.code)

    def __iter__(self):
        return iter(self.code)

    def __reversed__(self):
        return reversed(self.code)

    def __contains__(self, item: object) -> object:
        return item in self.code

    def find(self, sub, start=None, end=None):
        return self.code.find(sub, start, end)

    def rfind(self, sub, start=None, end=None):
        return self.code.rfind(sub, start, end)

    def index(self, sub, start=None, end=None):
        return self.code.index(sub, start, end)

    def rindex(self, sub, start=None, end=None):
        pass

    def count(self, sub, start=None, end=None):
        pass
