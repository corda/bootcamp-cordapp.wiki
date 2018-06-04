# TokenState solutions

    package java_bootcamp;

    import com.google.common.collect.ImmutableList;
    import net.corda.core.contracts.ContractState;
    import net.corda.core.identity.AbstractParty;
    import net.corda.core.identity.Party;

    import java.util.List;

    /* Our state, defining a shared fact on the ledger.
    * See src/main/kotlin/examples/IAmAState.java and
    * src/main/kotlin/examples/IAmAlsoAState.java for examples. */
    public class TokenState implements ContractState {
        private final Party issuer;
        private final Party recipient;
        private final int amount;

        public Party getIssuer() {
            return issuer;
        }

        public Party getRecipient() {
            return recipient;
        }

        public int getAmount() {
            return amount;
        }

        public TokenState(Party issuer, Party recipient, int amount) {
            this.issuer = issuer;
            this.recipient = recipient;
            this.amount = amount;
        }

        @Override
        public List<AbstractParty> getParticipants() {
            return ImmutableList.of(issuer, recipient);
        }
    }

# TokenContract solutions

    package java_bootcamp;

    import net.corda.core.contracts.Command;
    import net.corda.core.contracts.CommandData;
    import net.corda.core.contracts.Contract;
    import net.corda.core.contracts.ContractState;
    import net.corda.core.transactions.LedgerTransaction;

    import static net.corda.core.contracts.ContractsDSL.requireThat;

    /* Our contract, governing how our state will evolve over time.
    * See src/main/kotlin/examples/ExampleContract.java for an example. */
    public class TokenContract implements Contract {
        public static final String ID = "java_bootcamp.TokenContract";

        public static class Issue implements CommandData { }

        @Override
        public void verify(LedgerTransaction tx) throws IllegalArgumentException {
            requireThat(require -> {
                require.using("Transaction should have no inputs", tx.getInputStates().size() == 0);
                require.using("Transaction should have one output", tx.getOutputStates().size() == 1);
                require.using("Transaction should have one command", tx.getCommands().size() == 1);

                ContractState outputState = tx.getOutput(0);
                require.using("Output should be a TokenState", outputState instanceof TokenState);
                TokenState outputTokenState = (TokenState) outputState;
                require.using("Token amount should be positive", outputTokenState.getAmount() > 0);

                Command<CommandData> command = tx.getCommand(0);
                require.using("Command should be Issue", command.getValue() instanceof TokenContract.Issue);
                require.using("Issuer must sign the issuance",
                        command.getSigners().contains(outputTokenState.getIssuer().getOwningKey()));

                return null;
            });
        }
    }

# TokenIssueFlow solutions

    package java_bootcamp;

    import co.paralleluniverse.fibers.Suspendable;
    import net.corda.core.flows.*;
    import net.corda.core.identity.Party;
    import net.corda.core.transactions.SignedTransaction;
    import net.corda.core.transactions.TransactionBuilder;
    import net.corda.core.utilities.ProgressTracker;

    /* Our flow, automating the process of updating the ledger.
    * See src/main/java/examples/IAmAFlowPair.java for an example. */
    @InitiatingFlow
    @StartableByRPC
    public class TokenIssueFlow extends FlowLogic<SignedTransaction> {
        private final ProgressTracker progressTracker = new ProgressTracker();
        private final Party recipient;
        private final int amount;

        public TokenIssueFlow(Party recipient, int amount) {
            this.recipient = recipient;
            this.amount = amount;
        }

        @Override
        public ProgressTracker getProgressTracker() {
            return progressTracker;
        }

        @Suspendable
        @Override
        public SignedTransaction call() throws FlowException {
            // We choose our transaction's notary (the notary prevents double-spends).
            Party notary = getServiceHub().getNetworkMapCache().getNotaryIdentities().get(0);

            // We build our transaction.
            TransactionBuilder transactionBuilder = new TransactionBuilder(notary);
            transactionBuilder.addOutputState(new TokenState(getOurIdentity(), recipient, amount), TokenContract.ID);
            transactionBuilder.addCommand(new TokenContract.Issue(), getOurIdentity().getOwningKey());

            // We check our transaction is valid based on its contracts.
            transactionBuilder.verify(getServiceHub());

            // We sign the transaction with our private key, making it immutable.
            SignedTransaction signedTransaction = getServiceHub().signInitialTransaction(transactionBuilder);

            // We get the transaction notarised and recorded automatically by the platform.
            return subFlow(new FinalityFlow(signedTransaction));
        }
    }