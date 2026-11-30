//! A venue's instrument definitions for one session: the vendor's instrument number named as our symbol.

use std::collections::{BTreeMap, BTreeSet};

use dbn::decode::AsyncDbnDecoder;
use dbn::record::{InstrumentDefMsg, InstrumentDefRec};

use super::DepthRefusal;
use super::decode::instant;
use crate::common::market::Symbol;
use crate::common::market::order_book::InstrumentId;
use crate::common::time::SessionDate;

/// The instruments a venue defined on one session, by the symbol each names.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Instruments {
    symbols: BTreeMap<InstrumentId, Symbol>,
    /// Venue spellings our symbols cannot hold, such as a preferred share's.
    unspelled: BTreeSet<String>,
    /// Instruments defined under two symbols, or sharing a symbol with another, on the session; each names nothing.
    conflicted: BTreeSet<InstrumentId>,
}

/// The universe's names a venue defined on the session, and the names it did not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Named {
    pub instruments: BTreeMap<InstrumentId, Symbol>,
    pub absent: BTreeSet<Symbol>,
}

impl Instruments {
    /// Reads the definitions a venue sent on `session`, the Eastern day each was received on, out of a month's file.
    pub async fn decode(stored: &[u8], session: SessionDate) -> Result<Self, DepthRefusal> {
        let mut decoder = AsyncDbnDecoder::with_zstd(stored)
            .await
            .map_err(DepthRefusal::decoding)?;
        let mut defined = Vec::new();
        while let Some(record) = decoder
            .decode_record_ref()
            .await
            .map_err(DepthRefusal::decoding)?
        {
            let Some(definition) = record.get::<InstrumentDefMsg>() else {
                continue;
            };
            let known_at = instant(definition.ts_recv).map_err(DepthRefusal::decoding)?;
            if SessionDate::at(known_at) == session {
                defined.push((
                    InstrumentId::new(definition.hd.instrument_id),
                    definition
                        .raw_symbol()
                        .map_err(DepthRefusal::decoding)?
                        .to_string(),
                ));
            }
        }
        Ok(Self::from_definitions(defined))
    }

    /// Names each instrument by its venue spelling, a space read as the class separator our symbols write as a dot.
    pub fn from_definitions(defined: impl IntoIterator<Item = (InstrumentId, String)>) -> Self {
        let mut spellings: BTreeMap<InstrumentId, BTreeSet<String>> = BTreeMap::new();
        for (instrument, spelling) in defined {
            spellings.entry(instrument).or_default().insert(spelling);
        }
        let mut instruments = Self::default();
        for (instrument, spelled) in spellings {
            let mut spelled = spelled.into_iter();
            let spelling = match (spelled.next(), spelled.next()) {
                (Some(spelling), None) => spelling,
                (Some(_), Some(_)) | (None, Some(_) | None) => {
                    instruments.conflicted.insert(instrument);
                    continue;
                }
            };
            match Symbol::new(&spelling.replace(' ', ".")) {
                Ok(symbol) => {
                    instruments.symbols.insert(instrument, symbol);
                }
                Err(_) => {
                    instruments.unspelled.insert(spelling);
                }
            }
        }
        // Two instruments under one symbol would interleave two books in one ticker's states.
        let mut sharing: BTreeMap<Symbol, BTreeSet<InstrumentId>> = BTreeMap::new();
        for (instrument, symbol) in &instruments.symbols {
            sharing
                .entry(symbol.clone())
                .or_default()
                .insert(*instrument);
        }
        for shared in sharing.into_values().filter(|shared| shared.len() > 1) {
            for instrument in shared {
                instruments.symbols.remove(&instrument);
                instruments.conflicted.insert(instrument);
            }
        }
        instruments
    }

    /// The instruments naming a member of `universe`, and the members no instrument names.
    pub fn named(&self, universe: &BTreeSet<Symbol>) -> Named {
        let instruments: BTreeMap<InstrumentId, Symbol> = self
            .symbols
            .iter()
            .filter(|(_, symbol)| universe.contains(*symbol))
            .map(|(instrument, symbol)| (*instrument, symbol.clone()))
            .collect();
        let found: BTreeSet<&Symbol> = instruments.values().collect();
        let absent = universe
            .iter()
            .filter(|symbol| !found.contains(symbol))
            .cloned()
            .collect();
        Named {
            instruments,
            absent,
        }
    }

    pub fn unspelled(&self) -> &BTreeSet<String> {
        &self.unspelled
    }

    pub fn conflicted(&self) -> &BTreeSet<InstrumentId> {
        &self.conflicted
    }
}

#[cfg(test)]
mod tests {
    use dbn::encode::EncodeRecord;
    use dbn::encode::dbn::Encoder;
    use dbn::enums::{SType, Schema, rtype};
    use dbn::record::RecordHeader;

    use super::*;

    /// A synthetic definition of `instrument` as `spelling`, received at `received` nanoseconds.
    fn definition(instrument: u32, spelling: &str, received: u64) -> InstrumentDefMsg {
        let mut raw_symbol = [0; dbn::SYMBOL_CSTR_LEN];
        for (slot, byte) in raw_symbol.iter_mut().zip(spelling.bytes()) {
            *slot = byte as std::ffi::c_char;
        }
        InstrumentDefMsg {
            hd: RecordHeader::new::<InstrumentDefMsg>(
                rtype::INSTRUMENT_DEF,
                1,
                instrument,
                received,
            ),
            ts_recv: received,
            raw_symbol,
            ..Default::default()
        }
    }

    /// Definitions received on the session's Eastern day name their instruments; those of the day before do not.
    #[tokio::test]
    async fn test_only_the_session_days_definitions_are_read() {
        let metadata = dbn::Metadata::builder()
            .dataset("TEST.ITCH")
            .schema(Some(Schema::Definition))
            .start(0)
            .stype_in(Some(SType::RawSymbol))
            .stype_out(SType::InstrumentId)
            .build();
        // 2026-10-14 at 07:08 UTC, 03:08 Eastern, and a day earlier.
        let session_day = 1_791_961_680_000_000_000;
        let day = 86_400_000_000_000;
        let mut stored = Vec::new();
        {
            let mut encoder = Encoder::with_zstd(&mut stored, &metadata).unwrap();
            for record in [
                definition(1, "ABC", session_day - day),
                definition(2, "DEF", session_day - day),
                definition(2, "DEF", session_day),
                definition(3, "GHI B", session_day),
            ] {
                encoder.encode_record(&record).unwrap();
            }
        }
        let session =
            SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 10, 14).unwrap());
        let instruments = Instruments::decode(&stored, session).await.unwrap();
        let named = instruments.named(&BTreeSet::from([
            symbol("ABC"),
            symbol("DEF"),
            symbol("GHI.B"),
        ]));
        assert_eq!(
            named.instruments,
            BTreeMap::from([
                (InstrumentId::new(2), symbol("DEF")),
                (InstrumentId::new(3), symbol("GHI.B")),
            ])
        );
        assert_eq!(named.absent, BTreeSet::from([symbol("ABC")]));
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    #[test]
    fn test_a_space_spells_a_share_class_and_an_unspellable_name_is_kept_apart() {
        let instruments = Instruments::from_definitions([
            (InstrumentId::new(1), "ABC".to_string()),
            (InstrumentId::new(2), "ABC B".to_string()),
            (InstrumentId::new(4), "ABC-W".to_string()),
        ]);
        let universe = BTreeSet::from([symbol("ABC"), symbol("ABC.B"), symbol("XYZ")]);
        let named = instruments.named(&universe);
        assert_eq!(
            named.instruments,
            BTreeMap::from([
                (InstrumentId::new(1), symbol("ABC")),
                (InstrumentId::new(2), symbol("ABC.B")),
            ])
        );
        assert_eq!(named.absent, BTreeSet::from([symbol("XYZ")]));
        assert_eq!(
            instruments.unspelled(),
            &BTreeSet::from(["ABC-W".to_string()])
        );
    }

    #[test]
    fn test_an_instrument_defined_under_two_symbols_or_sharing_one_names_nothing() {
        let instruments = Instruments::from_definitions([
            (InstrumentId::new(1), "ABC".to_string()),
            (InstrumentId::new(1), "ABC".to_string()),
            (InstrumentId::new(2), "DEF".to_string()),
            (InstrumentId::new(2), "DEG".to_string()),
            (InstrumentId::new(3), "GHI B".to_string()),
            (InstrumentId::new(4), "GHI.B".to_string()),
        ]);
        let named = instruments.named(&BTreeSet::from([
            symbol("ABC"),
            symbol("DEF"),
            symbol("GHI.B"),
        ]));
        assert_eq!(
            named.instruments,
            BTreeMap::from([(InstrumentId::new(1), symbol("ABC"))])
        );
        assert_eq!(
            named.absent,
            BTreeSet::from([symbol("DEF"), symbol("GHI.B")])
        );
        assert_eq!(
            instruments.conflicted(),
            &BTreeSet::from([
                InstrumentId::new(2),
                InstrumentId::new(3),
                InstrumentId::new(4)
            ])
        );
    }
}
