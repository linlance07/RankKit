package io.github.linlance07.rankkit;

/**
 * Something a user did with an item, such as viewing or saving it.
 *
 * <p>Each action has a weight that sets how strongly it signals interest. The built-in actions
 * default to {@link #VIEW} = 1, {@link #SAVE} = 3 and {@link #PURCHASE} = 5. Create other actions
 * with {@link #of(String)} and give them a weight with {@link RankKit.Builder#weight}.
 *
 * @param key the action's name, such as {@code "view"} or {@code "add-to-cart"}
 */
public record Action(String key) {

    /** The user looked at the item. */
    public static final Action VIEW = new Action("view");

    /** The user saved the item for later, for example to a wishlist. */
    public static final Action SAVE = new Action("save");

    /** The user bought the item. */
    public static final Action PURCHASE = new Action("purchase");

    /**
     * Creates an action.
     *
     * @throws NullPointerException if {@code key} is null
     * @throws IllegalArgumentException if {@code key} is blank
     */
    public Action {
        Checks.requireNonBlank(key, "key");
    }

    /**
     * Returns the action with the given name.
     *
     * @param key the action's name, such as {@code "add-to-cart"}
     * @return the action
     */
    public static Action of(String key) {
        return new Action(key);
    }
}
