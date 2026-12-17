Order Management
===================================

.. meta::
   :description: Order Management functions are used to create, submit, cancel orders and more. You can see a list of them below: LumiBot documentation.

Order Management functions are used to create, submit, modify, cancel, and close orders and positions. For optional human or external approval before live broker submission, see :doc:`live_order_approval`.

.. currentmodule:: lumibot.strategies.strategy

.. autosummary::
    :toctree: strategy_methods.orders
    :template: strategy_methods_template.rst

        Strategy.create_order
        Strategy.submit_order
        Strategy.submit_orders
        Strategy.modify_order
        Strategy.cancel_order
        Strategy.cancel_orders
        Strategy.cancel_open_orders
        Strategy.close_position
        Strategy.close_positions
        Strategy.get_selling_order
        Strategy.sell_all
        Strategy.get_order
        Strategy.get_orders
        Strategy.get_tracked_assets
        Strategy.get_asset_potential_total
        Strategy.get_contract_exposure
        Strategy.get_quantity_for_notional
