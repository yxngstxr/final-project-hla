package kz.tickets.order;

/**
 * @param paymentMethod "card" succeeds, "decline" fails, "poison" cannot be processed (goes to the DLT)
 * @param strategy      how seats are reserved: atomic (default), pessimistic, optimistic, unsafe
 */
public record OrderRequest(long showId, String customer, int quantity, String paymentMethod, String strategy) {
}
