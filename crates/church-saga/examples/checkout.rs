//! A checkout across three services: once it goes through, once shipping fails and the charge and the reservation are undone.
//!
//! `cargo run -p church-saga --example checkout`

use church_saga::Saga;

async fn checkout(shipping_works: bool) {
    let outcome = Saga::start(
        "reserve stock",
        |quantity: u32| async move {
            println!("  reserve {quantity}");
            Ok::<_, String>(format!("reservation-{quantity}"))
        },
        |reservation: String| async move {
            println!("  undo: release {reservation}");
            Ok(())
        },
    )
    .then(
        "charge card",
        |reservation: String| async move {
            println!("  charge for {reservation}");
            Ok(format!("charge-for-{reservation}"))
        },
        |charge: String| async move {
            println!("  undo: refund {charge}");
            Ok(())
        },
    )
    .then_irreversible("ship", move |charge: String| async move {
        if shipping_works {
            println!("  ship ({charge})");
            Ok("tracking-42".to_string())
        } else {
            Err("the carrier is on strike".to_string())
        }
    })
    .run(3)
    .await;

    match &outcome.result {
        Ok(tracking) => println!("  done: {tracking}"),
        Err(failure) => println!(
            "  {failure}; undone: {:?}; everything undone: {}",
            outcome.compensated,
            outcome.fully_compensated()
        ),
    }
}

#[tokio::main]
async fn main() {
    println!("shipping works:");
    checkout(true).await;
    println!("shipping fails:");
    checkout(false).await;
}
