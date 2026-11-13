use rust_decimal::Decimal;
use std::collections::BTreeMap;

#[derive(Debug, PartialEq)]
pub struct Bid {
    price: Decimal,
    quantity: u64,
}

#[derive(Debug, PartialEq)]
pub struct Ask {
    price: Decimal,
    quantity: u64,
}

pub fn get_best_bids_and_asks_from_stream(stream: Vec<&[u8]>) -> (Vec<Bid>, Vec<Ask>) {
    // Bids stored with Reverse so highest price comes first
    let mut bids: BTreeMap<Decimal, u64> = BTreeMap::new();
    // Asks stored normally so lowest price comes first
    let mut asks: BTreeMap<Decimal, u64> = BTreeMap::new();

    for msg_bytes in stream {
        let Ok(val) = serde_json::from_slice::<serde_json::Value>(msg_bytes) else {
            continue;
        };

        // Determine event type
        if let Some(event) = val.get("event").and_then(|e| e.as_str()) {
            match event {
                "snapshot" => {
                    bids.clear();
                    asks.clear();
                    if let Some(raw_bids) = val.get("bids").and_then(|b| b.as_array()) {
                        for item in raw_bids {
                            if let Some(arr) = item.as_array() {
                                if arr.len() == 2 {
                                    if let (Ok(price), Ok(qty)) = (
                                        arr[0].as_str().unwrap_or("0").parse::<Decimal>(),
                                        arr[1].as_str().unwrap_or("0").parse::<u64>(),
                                    ) {
                                        if qty > 0 {
                                            bids.insert(price, qty);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if let Some(raw_asks) = val.get("asks").and_then(|a| a.as_array()) {
                        for item in raw_asks {
                            if let Some(arr) = item.as_array() {
                                if arr.len() == 2 {
                                    if let (Ok(price), Ok(qty)) = (
                                        arr[0].as_str().unwrap_or("0").parse::<Decimal>(),
                                        arr[1].as_str().unwrap_or("0").parse::<u64>(),
                                    ) {
                                        if qty > 0 {
                                            asks.insert(price, qty);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                "book" => {
                    if let Some(raw_bids) = val.get("bids").and_then(|b| b.as_array()) {
                        for item in raw_bids {
                            if let Some(arr) = item.as_array() {
                                if arr.len() == 2 {
                                    if let (Ok(price), Ok(qty)) = (
                                        arr[0].as_str().unwrap_or("0").parse::<Decimal>(),
                                        arr[1].as_str().unwrap_or("0").parse::<u64>(),
                                    ) {
                                        if qty == 0 {
                                            bids.remove(&price);
                                        } else {
                                            bids.insert(price, qty);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if let Some(raw_asks) = val.get("asks").and_then(|a| a.as_array()) {
                        for item in raw_asks {
                            if let Some(arr) = item.as_array() {
                                if arr.len() == 2 {
                                    if let (Ok(price), Ok(qty)) = (
                                        arr[0].as_str().unwrap_or("0").parse::<Decimal>(),
                                        arr[1].as_str().unwrap_or("0").parse::<u64>(),
                                    ) {
                                        if qty == 0 {
                                            asks.remove(&price);
                                        } else {
                                            asks.insert(price, qty);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                "trade" => {
                    // A trade hits the best available price on one of the sides.
                    // Depending on price, it matches best bid or best ask and decreases quantity.
                    if let (Some(price_str), Some(qty_str)) = (
                        val.get("price").and_then(|p| p.as_str()),
                        val.get("quantity").and_then(|q| q.as_str()),
                    ) {
                        if let (Ok(trade_price), Ok(trade_qty)) =
                            (price_str.parse::<Decimal>(), qty_str.parse::<u64>())
                        {
                            let is_bid_trade = bids.keys().any(|&p| p >= trade_price);

                            if is_bid_trade {
                                // Sweep all bids strictly greater than trade_price
                                bids.retain(|&p, _| p <= trade_price);
                                // Reduce quantity at trade_price
                                if let Some(&qty) = bids.get(&trade_price) {
                                    if qty <= trade_qty {
                                        bids.remove(&trade_price);
                                    } else {
                                        bids.insert(trade_price, qty - trade_qty);
                                    }
                                }
                            } else {
                                // Sweep all asks strictly less than trade_price
                                asks.retain(|&p, _| p >= trade_price);
                                // Reduce quantity at trade_price
                                if let Some(&qty) = asks.get(&trade_price) {
                                    if qty <= trade_qty {
                                        asks.remove(&trade_price);
                                    } else {
                                        asks.insert(trade_price, qty - trade_qty);
                                    }
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }
    // Extract top 5 bids (descending order of price)
    let best_bids: Vec<Bid> = bids
        .iter()
        .rev()
        .take(5)
        .map(|(&price, &quantity)| Bid { price, quantity })
        .collect();

    // Extract top 5 asks (ascending order of price)
    let best_asks: Vec<Ask> = asks
        .iter()
        .take(5)
        .map(|(&price, &quantity)| Ask { price, quantity })
        .collect();

    (best_bids, best_asks)
}

#[cfg(test)]
mod tests {
    use crate::{
        assignment_two_data::{get_best_bids_and_asks_from_stream, Ask, Bid},
        data_generator::{generate_stream, InputLevel},
    };
    use rust_decimal_macros::dec;

    #[test]
    fn test_data_snapshot() {
        let stream = generate_stream(InputLevel::One);

        let (best_bids, best_asks) = get_best_bids_and_asks_from_stream(stream);

        assert_eq!(
            best_bids,
            vec![
                Bid {
                    price: dec!(0.0024),
                    quantity: 24
                },
                Bid {
                    price: dec!(0.0023),
                    quantity: 11
                },
                Bid {
                    price: dec!(0.0022),
                    quantity: 22
                },
                Bid {
                    price: dec!(0.0021),
                    quantity: 87
                },
                Bid {
                    price: dec!(0.0020),
                    quantity: 24
                }
            ]
        );

        assert_eq!(
            best_asks,
            vec![
                Ask {
                    price: dec!(0.0026),
                    quantity: 10
                },
                Ask {
                    price: dec!(0.0027),
                    quantity: 4
                },
                Ask {
                    price: dec!(0.0028),
                    quantity: 51
                },
                Ask {
                    price: dec!(0.0029),
                    quantity: 20
                },
                Ask {
                    price: dec!(0.0030),
                    quantity: 1
                }
            ]
        );
    }

    #[test]
    fn test_data_without_final_trade() {
        let stream = generate_stream(InputLevel::Two);

        let (best_bids, best_asks) = get_best_bids_and_asks_from_stream(stream);

        assert_eq!(
            best_bids,
            vec![
                Bid {
                    price: dec!(0.0025),
                    quantity: 19
                },
                Bid {
                    price: dec!(0.0024),
                    quantity: 22
                },
                Bid {
                    price: dec!(0.0023),
                    quantity: 13
                },
                Bid {
                    price: dec!(0.0022),
                    quantity: 27
                },
                Bid {
                    price: dec!(0.0020),
                    quantity: 1230
                }
            ]
        );

        assert_eq!(
            best_asks,
            vec![
                Ask {
                    price: dec!(0.0027),
                    quantity: 4
                },
                Ask {
                    price: dec!(0.0028),
                    quantity: 51
                },
                Ask {
                    price: dec!(0.0029),
                    quantity: 20
                },
                Ask {
                    price: dec!(0.0033),
                    quantity: 44
                },
                Ask {
                    price: dec!(0.0039),
                    quantity: 9
                }
            ]
        );
    }

    #[test]
    fn test_data_with_final_trade() {
        let stream = generate_stream(InputLevel::Full);

        let (best_bids, best_asks) = get_best_bids_and_asks_from_stream(stream);

        assert_eq!(
            best_bids,
            vec![
                Bid {
                    price: dec!(0.0024),
                    quantity: 5
                },
                Bid {
                    price: dec!(0.0023),
                    quantity: 13
                },
                Bid {
                    price: dec!(0.0022),
                    quantity: 27
                },
                Bid {
                    price: dec!(0.0020),
                    quantity: 1230
                },
                Bid {
                    price: dec!(0.0019),
                    quantity: 12
                }
            ]
        );

        assert_eq!(
            best_asks,
            vec![
                Ask {
                    price: dec!(0.0027),
                    quantity: 4
                },
                Ask {
                    price: dec!(0.0028),
                    quantity: 51
                },
                Ask {
                    price: dec!(0.0029),
                    quantity: 20
                },
                Ask {
                    price: dec!(0.0033),
                    quantity: 44
                },
                Ask {
                    price: dec!(0.0039),
                    quantity: 9
                }
            ]
        );
    }
}
