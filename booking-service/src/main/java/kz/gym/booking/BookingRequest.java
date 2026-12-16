package kz.gym.booking;

/**
 * @param paymentMethod "card" succeeds, "decline" fails, "poison" cannot be processed (goes to the DLT)
 * @param strategy      how spots are reserved: atomic (default), pessimistic, optimistic, unsafe
 */
public record BookingRequest(long classId, String member, int spots, String paymentMethod, String strategy) {
}
