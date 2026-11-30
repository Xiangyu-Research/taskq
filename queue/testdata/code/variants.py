"""Test training variants (the toy recipe's variant)."""


class V_save:
    pass


class V_save_n470(V_save):
    SPLITS_DIR = "subsets"


class V_m(V_save):
    pass


class V_s(V_save):
    pass


class V_st(V_save):
    pass
