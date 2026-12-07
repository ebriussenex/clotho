use crate::app::{CommandError, Definite, Indefinite, Retryable};

const TIMEOUT: u8 = 0;
const TEMPORARILY_UNAVAILABLE: u8 = 11;
const MALFORMED_REQUEST: u8 = 12;
const CRASH: u8 = 13;

const ALL: [CommandError; 10] = [
    CommandError::Definite(Definite::Malformed),
    CommandError::Definite(Definite::WrongOwner),
    CommandError::Retryable(Retryable::Overloaded),
    CommandError::Retryable(Retryable::ShuttingDown),
    CommandError::Indefinite(Indefinite::OwnerTimeout),
    CommandError::Indefinite(Indefinite::ForwardCancelled),
    CommandError::Indefinite(Indefinite::UnexpectedReply),
    CommandError::Indefinite(Indefinite::PartiallyApplied),
    CommandError::Indefinite(Indefinite::Unrecognized),
    CommandError::Indefinite(Indefinite::Internal),
];

pub(super) fn to_code(error: CommandError) -> u8 {
    match error {
        CommandError::Definite(Definite::Malformed) => MALFORMED_REQUEST,
        CommandError::Definite(Definite::WrongOwner) | CommandError::Retryable(_) => {
            TEMPORARILY_UNAVAILABLE
        }
        CommandError::Indefinite(
            Indefinite::OwnerTimeout | Indefinite::ForwardCancelled | Indefinite::PartiallyApplied,
        ) => TIMEOUT,
        CommandError::Indefinite(
            Indefinite::UnexpectedReply | Indefinite::Unrecognized | Indefinite::Internal,
        ) => CRASH,
    }
}

pub(super) fn from_wire(code: u8, text: &str) -> CommandError {
    ALL.into_iter()
        .find(|error| to_code(*error) == code && error.to_string() == text)
        .unwrap_or(CommandError::Indefinite(Indefinite::Unrecognized))
}
